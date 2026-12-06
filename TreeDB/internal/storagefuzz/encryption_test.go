package storagefuzz_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/caching"
	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"go.uber.org/goleak"
)

func newEncryptionTestKeyRing(t testing.TB, keyID uint32, seed byte) *treedb.StaticKeyRing {
	t.Helper()
	key := make([]byte, crypto.AES256KeySize)
	for i := range key {
		key[i] = seed ^ byte(i*17+3)
	}
	ring, err := treedb.NewSingleKeyRing(keyID, key)
	if err != nil {
		t.Fatalf("NewSingleKeyRing(keyID=%d): %v", keyID, err)
	}
	return ring
}

type encryptionKVCase struct {
	name          string
	profile       treedb.Profile
	memtableMode  string
	compression   treedb.ValueLogCompressionMode
	blockCodec    treedb.ValueLogBlockCodec
	forcePointers bool
}

func (c encryptionKVCase) buildOptions(dir string, ring treedb.EncryptionKeyRing) treedb.Options {
	opts := treedb.OptionsFor(c.profile, dir)
	opts.EncryptionKeyRing = ring
	if c.memtableMode != "" {
		opts.MemtableMode = c.memtableMode
		if c.memtableMode == "cow_btree" {
			opts.COWMemtableLimits = treedb.DefaultCOWMemtableLimits()
		}
	}
	opts.FlushThreshold = 32 << 10
	opts.MemtableShards = 2
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.ForcePointers = c.forcePointers
	opts.ValueLog.Compression = c.compression
	if c.compression == treedb.ValueLogCompressionBlock {
		opts.ValueLog.BlockCodec = c.blockCodec
	}
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	return opts
}

func (c encryptionKVCase) isCOW() bool {
	return c.memtableMode == "cow_btree"
}

func TestStorageEncryptionSmoke(t *testing.T) {
	t.Run("kv_profiles_and_codecs", func(t *testing.T) {
		cases := []encryptionKVCase{
			{
				name:          "durable_off",
				profile:       treedb.ProfileCommandWALDurable,
				compression:   treedb.ValueLogCompressionOff,
				forcePointers: true,
			},
			{
				name:          "relaxed_snappy",
				profile:       treedb.ProfileCommandWALRelaxed,
				compression:   treedb.ValueLogCompressionBlock,
				blockCodec:    treedb.ValueLogBlockSnappy,
				forcePointers: true,
			},
			{
				name:          "nowal_lz4",
				profile:       treedb.ProfileNoWALFast,
				compression:   treedb.ValueLogCompressionBlock,
				blockCodec:    treedb.ValueLogBlockLZ4,
				forcePointers: true,
			},
			{
				name:          "durable_zstd",
				profile:       treedb.ProfileCommandWALDurable,
				compression:   treedb.ValueLogCompressionBlock,
				blockCodec:    treedb.ValueLogBlockZSTD,
				forcePointers: true,
			},
			{
				name:        "relaxed_dict",
				profile:     treedb.ProfileCommandWALRelaxed,
				compression: treedb.ValueLogCompressionDict,
			},
			{
				name:        "durable_auto",
				profile:     treedb.ProfileCommandWALDurable,
				compression: treedb.ValueLogCompressionAuto,
			},
			{
				name:          "durable_cow_btree_lz4",
				profile:       treedb.ProfileCommandWALDurable,
				memtableMode:  "cow_btree",
				compression:   treedb.ValueLogCompressionBlock,
				blockCodec:    treedb.ValueLogBlockLZ4,
				forcePointers: true,
			},
		}
		for idx, tc := range cases {
			tc := tc
			seed := int64(64390100 + idx)
			t.Run(tc.name, func(t *testing.T) {
				runEncryptedKVProgram(t, tc, seed, 48)
			})
		}
	})

	t.Run("ciphertext_non_plaintext_witness", func(t *testing.T) {
		runEncryptedNonPlaintextWitness(t)
	})

	t.Run("maintenance", func(t *testing.T) {
		smokeCodecs := []maintenanceCodecConfig{
			{
				name:          "vlog_off",
				compression:   treedb.ValueLogCompressionOff,
				forcePointers: true,
			},
			{
				name:          "vlog_block_zstd",
				compression:   treedb.ValueLogCompressionBlock,
				blockCodec:    treedb.ValueLogBlockZSTD,
				forcePointers: true,
			},
		}
		for idx, codec := range smokeCodecs {
			codec := codec
			t.Run("rewrite_gc_"+codec.name, func(t *testing.T) {
				runEncryptedMaintenanceWitness(t, treedb.ProfileCommandWALRelaxed, codec, int64(64390200+idx), false)
			})
		}
		t.Run("compact_index_nowal", func(t *testing.T) {
			runEncryptedCompactIndexControl(t, 64390250, 160)
		})
	})

	t.Run("fail_closed_negative_controls", func(t *testing.T) {
		runEncryptedFailClosedControls(t)
	})

	t.Run("concurrent_race_chaos", func(t *testing.T) {
		runEncryptedConcurrentRaceChaos(t, 64390300, 4, 24)
	})
}

func TestStorageEncryptionStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run encryption stress suite")
	}

	profiles := []treedb.Profile{
		treedb.ProfileCommandWALDurable,
		treedb.ProfileCommandWALRelaxed,
		treedb.ProfileNoWALFast,
	}
	codecs := allMaintenanceCodecConfigs()

	t.Run("kv_matrix", func(t *testing.T) {
		for pIdx, prof := range profiles {
			prof := prof
			for cIdx, codec := range codecs {
				codec := codec
				tc := encryptionKVCase{
					name:          fmt.Sprintf("%s_%s", prof, codec.name),
					profile:       prof,
					compression:   codec.compression,
					blockCodec:    codec.blockCodec,
					forcePointers: codec.forcePointers,
				}
				seed := int64(64391000 + pIdx*100 + cIdx)
				t.Run(tc.name, func(t *testing.T) {
					runEncryptedKVProgram(t, tc, seed, 96)
				})
			}
			cowCase := encryptionKVCase{
				name:          fmt.Sprintf("%s_cow_btree_zstd", prof),
				profile:       prof,
				memtableMode:  "cow_btree",
				compression:   treedb.ValueLogCompressionBlock,
				blockCodec:    treedb.ValueLogBlockZSTD,
				forcePointers: true,
			}
			t.Run(cowCase.name, func(t *testing.T) {
				runEncryptedKVProgram(t, cowCase, int64(64391500+pIdx), 80)
			})
		}
	})

	t.Run("maintenance_matrix", func(t *testing.T) {
		for pIdx, prof := range profiles {
			prof := prof
			for cIdx, codec := range codecs {
				codec := codec
				seed := int64(64392000 + pIdx*100 + cIdx)
				t.Run(fmt.Sprintf("%s_%s", prof, codec.name), func(t *testing.T) {
					runEncryptedMaintenanceWitness(t, prof, codec, seed, true)
				})
			}
		}
		t.Run("compact_index_nowal_stress", func(t *testing.T) {
			runEncryptedCompactIndexControl(t, 64392900, 400)
		})
	})

	t.Run("concurrent_race_chaos_stress", func(t *testing.T) {
		runEncryptedConcurrentRaceChaos(t, 64393000, 6, 60)
	})
}

func registerEncryptionGoLeakCheck(t testing.TB) {
	t.Helper()
	// Capture baseline BEFORE opening any DB so goroutines leaked during the
	// test are never masked by IgnoreCurrent().
	baseline := goleak.IgnoreCurrent()
	t.Cleanup(func() {
		goleak.VerifyNone(t,
			baseline,
			goleak.IgnoreAnyFunction("github.com/snissn/gomap/TreeDB/internal/memtable.(*HashSortedIndexer).sharedLoop"),
		)
	})
}

func runEncryptedKVProgram(t *testing.T, tc encryptionKVCase, seed int64, maxOps int) {
	t.Helper()
	registerEncryptionGoLeakCheck(t)

	dir := t.TempDir()
	ring := newEncryptionTestKeyRing(t, 1, byte(0x21+(seed&0x3f)))
	opts := tc.buildOptions(dir, ring)

	genCfg := storagefuzz.DefaultGenConfig()
	genCfg.MaxOps = maxOps
	genCfg.KeySpace = 24
	genCfg.AllowLargeValues = true
	genCfg.AllowDeleteRange = !tc.isCOW()
	genCfg.AllowSnapshots = true
	genCfg.AllowReopen = true
	rawProg := storagefuzz.GenerateProgram(seed, genCfg)
	prog, err := storagefuzz.DecodeProgram(rawProg)
	if err != nil {
		t.Fatalf("DecodeProgram: %v", err)
	}

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open(%s): %v", tc.name, err)
	}
	t.Cleanup(func() {
		if db != nil {
			_ = db.Close()
		}
	})
	verifyResolvedProfile(t, db, tc.profile, tc.name+"/open")

	oracle := storagefuzz.NewHistoryOracle()
	var held [storagefuzz.NumSnapshotSlots]heldSnapshot
	releaseAllSnapshots := func() {
		for i := range held {
			if held[i].snap != nil {
				_ = held[i].snap.Close()
				held[i] = heldSnapshot{}
			}
		}
	}
	t.Cleanup(releaseAllSnapshots)

	ordinaryDurable := tc.profile == treedb.ProfileCommandWALDurable

	for i, op := range prog.Ops {
		switch op.Kind {
		case storagefuzz.OpSet:
			v := op.Value.Materialize()
			if err := db.Set(op.Key, v); err != nil {
				t.Fatalf("%s op[%d] Set: %v", tc.name, i, err)
			}
			oracle.RecordSet(op.Key, v, ordinaryDurable)
		case storagefuzz.OpSetSync:
			v := op.Value.Materialize()
			if err := db.SetSync(op.Key, v); err != nil {
				t.Fatalf("%s op[%d] SetSync: %v", tc.name, i, err)
			}
			oracle.RecordSet(op.Key, v, true)
		case storagefuzz.OpDelete:
			if err := db.Delete(op.Key); err != nil {
				t.Fatalf("%s op[%d] Delete: %v", tc.name, i, err)
			}
			oracle.RecordDelete(op.Key, ordinaryDurable)
		case storagefuzz.OpDeleteSync:
			if err := db.DeleteSync(op.Key); err != nil {
				t.Fatalf("%s op[%d] DeleteSync: %v", tc.name, i, err)
			}
			oracle.RecordDelete(op.Key, true)
		case storagefuzz.OpDeleteRange:
			start, end := op.RangeBounds()
			err := db.DeleteRange(start, end)
			if err != nil {
				if errors.Is(err, caching.ErrCOWUnsupported) || errors.Is(err, treedb.ErrBatchDeleteRangeTooLarge) {
					continue
				}
				t.Fatalf("%s op[%d] DeleteRange: %v", tc.name, i, err)
			}
			oracle.RecordDeleteRange(start, end, ordinaryDurable)
		case storagefuzz.OpBatch:
			if len(op.BatchOps) == 0 {
				continue
			}
			b := db.NewBatch()
			skipped := false
			for _, sub := range op.BatchOps {
				var subErr error
				switch sub.Kind {
				case storagefuzz.BatchSet:
					subErr = b.Set(sub.Key, sub.Value.Materialize())
				case storagefuzz.BatchDelete:
					subErr = b.Delete(sub.Key)
				case storagefuzz.BatchDeleteRange:
					start, end := sub.RangeBounds()
					subErr = b.DeleteRange(start, end)
				}
				if subErr != nil {
					if sub.Kind == storagefuzz.BatchDeleteRange && (errors.Is(subErr, caching.ErrCOWUnsupported) || errors.Is(subErr, treedb.ErrBatchDeleteRangeTooLarge)) {
						skipped = true
						break
					}
					_ = b.Close()
					t.Fatalf("%s op[%d] batch sub-op: %v", tc.name, i, subErr)
				}
			}
			if skipped {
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
				if errors.Is(wErr, caching.ErrCOWUnsupported) || errors.Is(wErr, treedb.ErrBatchDeleteRangeTooLarge) {
					continue
				}
				t.Fatalf("%s op[%d] batch write: %v", tc.name, i, wErr)
			}
			oracle.RecordBatch(op.BatchOps, op.Sync || ordinaryDurable)
		case storagefuzz.OpGet:
			got, err := db.Get(op.Key)
			if err != nil {
				t.Fatalf("%s op[%d] Get(%q): %v", tc.name, i, op.Key, err)
			}
			has, err := db.Has(op.Key)
			if err != nil {
				t.Fatalf("%s op[%d] Has(%q): %v", tc.name, i, op.Key, err)
			}
			want, ok := oracle.Current().Get(op.Key)
			if !ok {
				if got != nil || has {
					t.Fatalf("%s op[%d] Get(%q)=%#v Has=%v want absent", tc.name, i, op.Key, got, has)
				}
			} else {
				if !has || got == nil || !bytes.Equal(got, want) {
					t.Fatalf("%s op[%d] Get(%q) has=%v len=%d want len=%d", tc.name, i, op.Key, has, len(got), len(want))
				}
			}
		case storagefuzz.OpAcquireSnapshot:
			slot := int(op.SnapSlot) % storagefuzz.NumSnapshotSlots
			if held[slot].snap != nil {
				_ = held[slot].snap.Close()
			}
			snap := db.AcquireSnapshot()
			if snap == nil {
				t.Fatalf("%s op[%d] AcquireSnapshot returned nil", tc.name, i)
			}
			held[slot] = heldSnapshot{snap: snap, model: oracle.Current().Clone()}
		case storagefuzz.OpVerifySnapshot:
			slot := int(op.SnapSlot) % storagefuzz.NumSnapshotSlots
			if held[slot].snap != nil {
				start, end := op.RangeBounds()
				verifySnapshot(t, held[slot], start, end, fmt.Sprintf("%s/op[%d]/snap[%d]", tc.name, i, slot))
			}
		case storagefuzz.OpReleaseSnapshot:
			slot := int(op.SnapSlot) % storagefuzz.NumSnapshotSlots
			if held[slot].snap != nil {
				if err := held[slot].snap.Close(); err != nil {
					t.Fatalf("%s op[%d] snap.Close: %v", tc.name, i, err)
				}
				held[slot] = heldSnapshot{}
			}
		case storagefuzz.OpCheckpoint:
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("%s op[%d] Checkpoint: %v", tc.name, i, err)
			}
			oracle.RecordBarrier(fmt.Sprintf("op[%d]/Checkpoint", i))
		case storagefuzz.OpCloseAndReopen:
			releaseAllSnapshots()
			if err := db.Close(); err != nil {
				t.Fatalf("%s op[%d] Close: %v", tc.name, i, err)
			}
			db = nil
			oracle.RecordBarrier(fmt.Sprintf("op[%d]/Close", i))

			reopened, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("%s op[%d] Reopen: %v", tc.name, i, err)
			}
			db = reopened
			verifyResolvedProfile(t, db, tc.profile, fmt.Sprintf("%s/op[%d]/reopen", tc.name, i))
			gotMap := dumpDBMap(t, db)
			if err := oracle.ValidateRecovered(gotMap, storagefuzz.RecoveryClean); err != nil {
				t.Fatalf("%s op[%d] clean reopen oracle mismatch: %v", tc.name, i, err)
			}
		}
	}

	// Verify any still-held snapshots before final close.
	for slot, hs := range held {
		if hs.snap != nil {
			verifySnapshot(t, hs, nil, nil, fmt.Sprintf("%s/final/snap[%d]", tc.name, slot))
		}
	}
	releaseAllSnapshots()

	if err := oracle.ValidateRecovered(dumpDBMap(t, db), storagefuzz.RecoveryClean); err != nil {
		t.Fatalf("%s live final oracle mismatch: %v", tc.name, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("%s final Close: %v", tc.name, err)
	}
	db = nil
	oracle.RecordBarrier("final/Close")

	// Clean reopen parity check.
	finalDB, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s final Reopen: %v", tc.name, err)
	}
	t.Cleanup(func() {
		if finalDB != nil {
			_ = finalDB.Close()
		}
	})
	verifyResolvedProfile(t, finalDB, tc.profile, tc.name+"/final-reopen")
	finalMap := dumpDBMap(t, finalDB)
	if err := oracle.ValidateRecovered(finalMap, storagefuzz.RecoveryClean); err != nil {
		t.Fatalf("%s final reopen oracle mismatch: %v", tc.name, err)
	}
	if err := finalDB.Close(); err != nil {
		t.Fatalf("%s finalDB Close: %v", tc.name, err)
	}
	finalDB = nil

	// Read-only reopen parity check with matching key ring (skip for cow_btree,
	// which intentionally rejects ReadOnly via caching.ErrCOWUnsupported).
	if !tc.isCOW() {
		roOpts := opts
		roOpts.ReadOnly = true
		roDB, err := treedb.Open(roOpts)
		if err != nil {
			t.Fatalf("%s read-only Reopen: %v", tc.name, err)
		}
		t.Cleanup(func() {
			if roDB != nil {
				_ = roDB.Close()
			}
		})
		if err := oracle.ValidateRecovered(dumpDBMap(t, roDB), storagefuzz.RecoveryClean); err != nil {
			t.Fatalf("%s read-only reopen oracle mismatch: %v", tc.name, err)
		}
		if err := roDB.Close(); err != nil {
			t.Fatalf("%s roDB Close: %v", tc.name, err)
		}
		roDB = nil
	}
}

func runEncryptedNonPlaintextWitness(t *testing.T) {
	t.Helper()
	registerEncryptionGoLeakCheck(t)

	dir := t.TempDir()
	ring := newEncryptionTestKeyRing(t, 7, 0x5A)
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.EncryptionKeyRing = ring
	opts.ValueLog.Compression = treedb.ValueLogCompressionOff
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.ForcePointers = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	t.Cleanup(func() {
		if db != nil {
			_ = db.Close()
		}
	})

	const (
		vlogNeedle = "STORAGEFUZZ-VLOG-SECRET-SENTINEL-7F3A9C12"
		walNeedle  = "STORAGEFUZZ-WAL-SECRET-SENTINEL-4E8B2D65"
	)
	vlogKey := []byte("enc/witness/vlog-key")
	vlogVal := bytes.Repeat([]byte(vlogNeedle+"-"), 16)
	walKey := []byte("enc/witness/wal-key")
	walVal := bytes.Repeat([]byte(walNeedle+"-"), 16)

	// Write sentinel #1 and checkpoint so it is flushed into value_vlog.
	if err := db.SetSync(vlogKey, vlogVal); err != nil {
		t.Fatalf("SetSync(vlog): %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Write sentinel #2 via SetSync so it is fsynced into an active Command WAL segment.
	if err := db.SetSync(walKey, walVal); err != nil {
		t.Fatalf("SetSync(wal): %v", err)
	}

	// Scan active WAL files while sentinel #2 is uncheckpointed in WAL, verifying
	// both that an occupied encrypted WAL frame exists and zero plaintext leaks.
	walChecked, walEncryptedFrames := assertNoPlaintextInMatchingFiles(t, dir, "wal", [][]byte{
		[]byte(vlogNeedle),
		[]byte(walNeedle),
	})
	if walChecked == 0 || walEncryptedFrames == 0 {
		t.Fatalf("expected at least one non-empty wal file with an occupied encrypted frame under %s (files=%d encFrames=%d)", dir, walChecked, walEncryptedFrames)
	}

	// Checkpoint and close so both sentinels reside in value_vlog on disk.
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(2): %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db = nil

	vlogChecked, vlogEncryptedFrames := assertNoPlaintextInMatchingFiles(t, dir, "value_vlog", [][]byte{
		[]byte(vlogNeedle),
		[]byte(walNeedle),
	})
	if vlogChecked == 0 || vlogEncryptedFrames == 0 {
		t.Fatalf("expected at least one non-empty value_vlog file with an occupied encrypted frame under %s (files=%d encFrames=%d)", dir, vlogChecked, vlogEncryptedFrames)
	}

	// Reopen with matching key ring and verify both sentinels read back identically.
	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	t.Cleanup(func() {
		if reopened != nil {
			_ = reopened.Close()
		}
	})
	gotVLog, err := reopened.Get(vlogKey)
	if err != nil || !bytes.Equal(gotVLog, vlogVal) {
		t.Fatalf("reopened.Get(vlogKey) err=%v len=%d want len=%d", err, len(gotVLog), len(vlogVal))
	}
	gotWAL, err := reopened.Get(walKey)
	if err != nil || !bytes.Equal(gotWAL, walVal) {
		t.Fatalf("reopened.Get(walKey) err=%v len=%d want len=%d", err, len(gotWAL), len(walVal))
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("reopened.Close: %v", err)
	}
	reopened = nil
}

const (
	walStreamSegmentHeaderSize = 8
	walSegmentFlagEncrypted    = uint32(1 << 30)
	walSegmentLenMask          = uint32(0x3fffffff)
)

func hasOccupiedEncryptedFrame(dirSubstr string, raw []byte) bool {
	switch dirSubstr {
	case "wal":
		if len(raw) < walStreamSegmentHeaderSize+crypto.FrameOverhead {
			return false
		}
		lengthField := binary.LittleEndian.Uint32(raw[0:4])
		if lengthField&walSegmentFlagEncrypted == 0 {
			return false
		}
		segLen := int(lengthField & walSegmentLenMask)
		return segLen > crypto.FrameOverhead && walStreamSegmentHeaderSize+segLen <= len(raw)
	case "value_vlog":
		if len(raw) < valuelog.HeaderSize+valuelog.FrameHeaderSize+crypto.FrameOverhead {
			return false
		}
		if raw[4] != valuelog.Version || raw[5]&0x01 == 0 {
			return false
		}
		valLen := int(binary.LittleEndian.Uint32(raw[16:20]))
		if valLen < valuelog.FrameHeaderSize+crypto.FrameOverhead || valuelog.HeaderSize+valLen > len(raw) {
			return false
		}
		return raw[valuelog.HeaderSize] == valuelog.FrameVersion &&
			raw[valuelog.HeaderSize+1]&valuelog.FrameFlagEncrypted != 0
	default:
		return false
	}
}

func isLockFileName(name string) bool {
	return name == "LOCK" || strings.HasSuffix(strings.ToLower(name), ".lock")
}

func assertNoPlaintextInMatchingFiles(t testing.TB, rootDir, dirSubstr string, needles [][]byte) (checked int, encryptedFiles int) {
	t.Helper()
	err := filepath.WalkDir(rootDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || isLockFileName(d.Name()) {
			return nil
		}
		rel, err := filepath.Rel(rootDir, path)
		if err != nil {
			return err
		}
		slashRel := filepath.ToSlash(rel)
		if !strings.Contains(slashRel, "/"+dirSubstr+"/") && !strings.HasPrefix(slashRel, dirSubstr+"/") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if len(raw) == 0 {
			return nil
		}
		checked++
		if hasOccupiedEncryptedFrame(dirSubstr, raw) {
			encryptedFiles++
		}
		for _, needle := range needles {
			if bytes.Contains(raw, needle) {
				t.Fatalf("plaintext sentinel %q leaked verbatim in %s", needle, rel)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%s): %v", rootDir, err)
	}
	return checked, encryptedFiles
}

func runEncryptedMaintenanceWitness(t *testing.T, profile treedb.Profile, codec maintenanceCodecConfig, seed int64, stress bool) {
	t.Helper()
	registerEncryptionGoLeakCheck(t)

	dir := t.TempDir()
	ring := newEncryptionTestKeyRing(t, 3, byte(0x41+(seed&0x3f)))
	opts := buildMaintenanceOptions(dir, profile, codec)
	opts.EncryptionKeyRing = ring

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open(%s): %v", codec.name, err)
	}
	t.Cleanup(func() {
		if db != nil {
			_ = db.Close()
		}
	})

	rng := rand.New(rand.NewSource(seed))
	model := storagefuzz.NewModel()

	keyCount := 180
	rounds := 3
	if stress {
		keyCount = 360
		rounds = 4
	}

	makeVal := func(round, idx int) []byte {
		desc := storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValuePattern((round + idx) % 3),
			Seed:    uint16((round*997 + idx*31 + int(seed)) & 0xffff),
			Length:  uint32(1024 + (idx%5)*256),
		}
		return desc.Materialize()
	}

	for r := 0; r < rounds; r++ {
		b := db.NewBatch()
		for i := 0; i < keyCount; i++ {
			k := []byte(fmt.Sprintf("enc-maint/%05d/padding-key", i))
			if r == rounds-1 && i%3 == 0 {
				if err := b.Delete(k); err != nil {
					_ = b.Close()
					t.Fatalf("round %d Delete: %v", r, err)
				}
				model.Delete(k)
				continue
			}
			v := makeVal(r, i)
			if err := b.Set(k, v); err != nil {
				_ = b.Close()
				t.Fatalf("round %d Set: %v", r, err)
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

	// Reopen once so value-log segments are sealed and eligible for rewrite/GC.
	if err := db.Close(); err != nil {
		t.Fatalf("%s pre-maintenance Close: %v", codec.name, err)
	}
	db = nil
	db, err = treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s pre-maintenance Reopen: %v", codec.name, err)
	}

	preRewriteModel := model.Clone()
	oldSnap := db.AcquireSnapshot()
	if oldSnap == nil {
		t.Fatalf("%s AcquireSnapshot returned nil", codec.name)
	}
	t.Cleanup(func() {
		if oldSnap != nil {
			_ = oldSnap.Close()
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rewriteStats, err := db.ValueLogRewriteOnline(ctx, treedb.ValueLogRewriteOnlineOptions{
		BatchSize:     32,
		SyncEachBatch: true,
	})
	if err != nil {
		t.Fatalf("%s ValueLogRewriteOnline: %v", codec.name, err)
	}
	if rewriteStats.ValueRecordsCopied == 0 || rewriteStats.RecordsCopied == 0 || rewriteStats.BytesAfter == 0 {
		t.Fatalf("%s ValueLogRewriteOnline skipped physical work: stats=%+v", codec.name, rewriteStats)
	}

	// Mutate keys while oldSnap is held, then verify oldSnap reads exact pre-rewrite state.
	for i := 0; i < 12; i++ {
		idx := rng.Intn(keyCount)
		k := []byte(fmt.Sprintf("enc-maint/%05d/padding-key", idx))
		v := makeVal(rounds+1, idx)
		if err := db.Set(k, v); err != nil {
			t.Fatalf("%s post-rewrite Set: %v", codec.name, err)
		}
		model.Set(k, v)
	}
	verifySnapshot(t, heldSnapshot{snap: oldSnap, model: preRewriteModel}, nil, nil, codec.name+"-enc-old-snap")
	if err := oldSnap.Close(); err != nil {
		t.Fatalf("%s oldSnap.Close: %v", codec.name, err)
	}
	oldSnap = nil

	// Seed ephemeral incompressible segments, checkpoint, delete, and checkpoint
	// twice so ValueLogGC strictly deletes >= 1 unreachable encrypted segment.
	const gcTempKeys = 48
	b := db.NewBatch()
	for i := 0; i < gcTempKeys; i++ {
		k := []byte(fmt.Sprintf("enc-gc-temp/%04d", i))
		v := storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValPatternIncompressible,
			Seed:    uint16((int(seed) + 7001 + i) & 0xffff),
			Length:  4096,
		}.Materialize()
		if err := b.Set(k, v); err != nil {
			_ = b.Close()
			t.Fatalf("%s gc-temp Set: %v", codec.name, err)
		}
		model.Set(k, v)
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		t.Fatalf("%s gc-temp Write: %v", codec.name, err)
	}
	_ = b.Close()
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s gc-temp Checkpoint: %v", codec.name, err)
	}

	del := db.NewBatch()
	for i := 0; i < gcTempKeys; i++ {
		k := []byte(fmt.Sprintf("enc-gc-temp/%04d", i))
		if err := del.Delete(k); err != nil {
			_ = del.Close()
			t.Fatalf("%s gc-temp Delete: %v", codec.name, err)
		}
		model.Delete(k)
	}
	if err := del.Write(); err != nil {
		_ = del.Close()
		t.Fatalf("%s gc-temp Delete Write: %v", codec.name, err)
	}
	_ = del.Close()
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s gc-temp post-delete Checkpoint #1: %v", codec.name, err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s gc-temp post-delete Checkpoint #2: %v", codec.name, err)
	}

	gcStats, err := db.ValueLogGC(ctx, treedb.ValueLogGCOptions{Mode: treedb.ValueLogGCModeStrict})
	if err != nil {
		t.Fatalf("%s ValueLogGC: %v", codec.name, err)
	}
	if gcStats.SegmentsDeleted == 0 {
		t.Fatalf("%s expected ValueLogGC to delete >= 1 unreachable encrypted segment (gcStats=%+v)", codec.name, gcStats)
	}

	if err := model.EqualMap(dumpDBMap(t, db)); err != nil {
		t.Fatalf("%s live post-maintenance model mismatch: %v", codec.name, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("%s post-maintenance Close: %v", codec.name, err)
	}
	db = nil

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s post-maintenance Reopen: %v", codec.name, err)
	}
	t.Cleanup(func() {
		if reopened != nil {
			_ = reopened.Close()
		}
	})
	if err := model.EqualMap(dumpDBMap(t, reopened)); err != nil {
		t.Fatalf("%s post-maintenance reopen model mismatch: %v", codec.name, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("%s reopened Close: %v", codec.name, err)
	}
	reopened = nil
}

func runEncryptedCompactIndexControl(t *testing.T, seed int64, keyCount int) {
	t.Helper()
	registerEncryptionGoLeakCheck(t)

	dir := t.TempDir()
	ring := newEncryptionTestKeyRing(t, 4, 0x6B)
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.EncryptionKeyRing = ring
	opts.FlushThreshold = 16 << 10
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.AllowOuterLeafZSTD = true
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open encrypted ProfileNoWALFast: %v", err)
	}
	t.Cleanup(func() {
		if db != nil {
			_ = db.Close()
		}
	})

	model := storagefuzz.NewModel()
	for round := 0; round < 3; round++ {
		for i := 0; i < keyCount; i++ {
			k := []byte(fmt.Sprintf("enc-compact/%05d", i))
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
			t.Fatalf("Checkpoint(round=%d): %v", round, err)
		}
	}

	if err := db.CompactIndex(); err != nil {
		t.Fatalf("CompactIndex(encrypted): %v", err)
	}
	if err := model.EqualMap(dumpDBMap(t, db)); err != nil {
		t.Fatalf("live parity mismatch after encrypted CompactIndex: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close after CompactIndex: %v", err)
	}
	db = nil

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Reopen after CompactIndex: %v", err)
	}
	t.Cleanup(func() {
		if reopened != nil {
			_ = reopened.Close()
		}
	})
	if err := model.EqualMap(dumpDBMap(t, reopened)); err != nil {
		t.Fatalf("reopen parity mismatch after encrypted CompactIndex: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("reopened Close: %v", err)
	}
	reopened = nil
}

func runEncryptedFailClosedControls(t *testing.T) {
	t.Helper()
	registerEncryptionGoLeakCheck(t)

	ringValid := newEncryptionTestKeyRing(t, 1, 0x33)
	ringWrongKey := newEncryptionTestKeyRing(t, 1, 0x99)
	ringWrongID := newEncryptionTestKeyRing(t, 2, 0x33)

	// Part A: value_vlog fail-closed controls (missing key, wrong key, unknown key ID, payload byte-flip).
	t.Run("value_vlog_controls", func(t *testing.T) {
		dir := t.TempDir()
		baseOpts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		baseOpts.EncryptionKeyRing = ringValid
		baseOpts.ValueLog.Compression = treedb.ValueLogCompressionOff
		baseOpts.ValueLog.PointerThreshold = 64
		baseOpts.ValueLog.ForcePointers = true
		baseOpts.BackgroundCheckpointInterval = -1
		baseOpts.BackgroundCheckpointIdleDuration = -1

		db, err := treedb.Open(baseOpts)
		if err != nil {
			t.Fatalf("Open(initial): %v", err)
		}
		t.Cleanup(func() {
			if db != nil {
				_ = db.Close()
			}
		})

		keys := make([][]byte, 8)
		vals := make([][]byte, 8)
		for i := range keys {
			keys[i] = []byte(fmt.Sprintf("fc-vlog-key-%02d", i))
			vals[i] = bytes.Repeat([]byte(fmt.Sprintf("fc-vlog-secret-%02d-", i)), 32)
			if err := db.SetSync(keys[i], vals[i]); err != nil {
				t.Fatalf("SetSync(%d): %v", i, err)
			}
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		db = nil

		// Positive control: intact DB opens and reads cleanly with valid key
		// directly on dir (preserving stable resource physical identity).
		intactDB, err := treedb.Open(baseOpts)
		if err != nil {
			t.Fatalf("positive control Open: %v", err)
		}
		t.Cleanup(func() {
			if intactDB != nil {
				_ = intactDB.Close()
			}
		})
		for i := range keys {
			got, err := intactDB.Get(keys[i])
			if err != nil || !bytes.Equal(got, vals[i]) {
				t.Fatalf("positive control Get(%d): err=%v len=%d want %d", i, err, len(got), len(vals[i]))
			}
		}
		if err := intactDB.Close(); err != nil {
			t.Fatalf("positive control Close: %v", err)
		}
		intactDB = nil

		// Missing key, wrong key, unknown key ID -> fail closed on Open or Get.
		assertKeyFailure := func(label string, ring treedb.EncryptionKeyRing, wantErr error) {
			t.Helper()
			cOpts := baseOpts
			cOpts.ReadOnly = true
			cOpts.EncryptionKeyRing = ring
			cDB, openErr := treedb.Open(cOpts)
			if openErr != nil {
				if !errors.Is(openErr, wantErr) {
					t.Fatalf("%s: Open err=%v want %v", label, openErr, wantErr)
				}
				return
			}
			t.Cleanup(func() {
				if cDB != nil {
					_ = cDB.Close()
				}
			})
			_, getErr := cDB.Get(keys[0])
			if !errors.Is(getErr, wantErr) {
				t.Fatalf("%s: Get err=%v want %v", label, getErr, wantErr)
			}
			_ = cDB.Close()
			cDB = nil
		}
		assertKeyFailure("missing_key", nil, treedb.ErrMissingKeyRing)
		assertKeyFailure("wrong_key", ringWrongKey, treedb.ErrAuthFailed)
		assertKeyFailure("unknown_key_id", ringWrongID, treedb.ErrEncryptionKeyNotFound)

		// Occupied value_vlog frame AEAD tamper directly on dir (with outer CRC32
		// recomputed so AEAD authentication itself must catch the tamper with ErrAuthFailed).
		tamperedPath := flipByteInOccupiedValueLogFrame(t, dir)
		tDB, openErr := treedb.Open(baseOpts)
		if openErr != nil {
			if !errors.Is(openErr, treedb.ErrAuthFailed) {
				t.Fatalf("tampered value_vlog %s: Open err=%v want ErrAuthFailed", tamperedPath, openErr)
			}
			return
		}
		t.Cleanup(func() {
			if tDB != nil {
				_ = tDB.Close()
			}
		})
		var sawErr error
		for i := range keys {
			if _, err := tDB.Get(keys[i]); err != nil {
				sawErr = err
				break
			}
		}
		_ = tDB.Close()
		tDB = nil
		if !errors.Is(sawErr, treedb.ErrAuthFailed) {
			t.Fatalf("tampered value_vlog %s: Get err=%v want ErrAuthFailed", tamperedPath, sawErr)
		}
	})

	// Part B: WAL fail-closed controls (positive control, missing key, wrong key, occupied WAL frame payload byte-flip).
	t.Run("wal_controls", func(t *testing.T) {
		dir := t.TempDir()
		baseOpts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		baseOpts.EncryptionKeyRing = ringValid
		baseOpts.ValueLog.Compression = treedb.ValueLogCompressionOff
		baseOpts.BackgroundCheckpointInterval = -1
		baseOpts.BackgroundCheckpointIdleDuration = -1

		db, err := treedb.Open(baseOpts)
		if err != nil {
			t.Fatalf("Open(wal-initial): %v", err)
		}
		t.Cleanup(func() {
			if db != nil {
				_ = db.Close()
			}
		})

		walKey := []byte("fc-wal-uncheckpointed-key")
		walVal := bytes.Repeat([]byte("fc-wal-secret-payload-"), 24)
		if err := db.SetSync(walKey, walVal); err != nil {
			t.Fatalf("SetSync(wal): %v", err)
		}

		// Snapshot the directory BEFORE Checkpoint/Close so the uncheckpointed
		// encrypted Command WAL frame must be replayed on reopen.
		snapDir := filepath.Join(t.TempDir(), "wal_snapshot")
		copyEncDir(t, dir, snapDir)

		if err := db.Close(); err != nil {
			t.Fatalf("Close(wal-initial): %v", err)
		}
		db = nil

		// Positive control: intact snapshot replays encrypted WAL and recovers walKey.
		posDir := filepath.Join(t.TempDir(), "wal_positive")
		copyEncDir(t, snapDir, posDir)
		posOpts := baseOpts
		posOpts.Dir = posDir
		posDB, err := treedb.Open(posOpts)
		if err != nil {
			t.Fatalf("WAL positive control Open: %v", err)
		}
		t.Cleanup(func() {
			if posDB != nil {
				_ = posDB.Close()
			}
		})
		got, err := posDB.Get(walKey)
		if err != nil || !bytes.Equal(got, walVal) {
			t.Fatalf("WAL positive control Get: err=%v len=%d want %d", err, len(got), len(walVal))
		}
		if err := posDB.Close(); err != nil {
			t.Fatalf("WAL positive control Close: %v", err)
		}
		posDB = nil

		// Missing key on WAL replay -> fail closed with ErrMissingKeyRing.
		noKeyDir := filepath.Join(t.TempDir(), "wal_no_key")
		copyEncDir(t, snapDir, noKeyDir)
		noKeyOpts := baseOpts
		noKeyOpts.Dir = noKeyDir
		noKeyOpts.EncryptionKeyRing = nil
		if d, err := treedb.Open(noKeyOpts); err == nil {
			_ = d.Close()
			t.Fatalf("WAL missing key: expected Open to fail closed with ErrMissingKeyRing, succeeded")
		} else if !errors.Is(err, treedb.ErrMissingKeyRing) {
			t.Fatalf("WAL missing key: Open err=%v want ErrMissingKeyRing", err)
		}

		// Wrong key on WAL replay -> fail closed with ErrAuthFailed.
		wrongKeyDir := filepath.Join(t.TempDir(), "wal_wrong_key")
		copyEncDir(t, snapDir, wrongKeyDir)
		wrongKeyOpts := baseOpts
		wrongKeyOpts.Dir = wrongKeyDir
		wrongKeyOpts.EncryptionKeyRing = ringWrongKey
		if d, err := treedb.Open(wrongKeyOpts); err == nil {
			_ = d.Close()
			t.Fatalf("WAL wrong key: expected Open to fail closed with ErrAuthFailed, succeeded")
		} else if !errors.Is(err, treedb.ErrAuthFailed) {
			t.Fatalf("WAL wrong key: Open err=%v want ErrAuthFailed", err)
		}

		// Occupied WAL frame AEAD tamper (with outer CRC32 recomputed so AEAD
		// authentication itself catches the tamper with ErrAuthFailed).
		tamperWALDir := filepath.Join(t.TempDir(), "wal_tamper")
		copyEncDir(t, snapDir, tamperWALDir)
		tamperedWAL := flipByteInOccupiedWALFrame(t, tamperWALDir)
		tamperOpts := baseOpts
		tamperOpts.Dir = tamperWALDir
		if d, err := treedb.Open(tamperOpts); err == nil {
			_ = d.Close()
			t.Fatalf("tampered WAL %s: expected Open to fail closed with ErrAuthFailed, succeeded", tamperedWAL)
		} else if !errors.Is(err, treedb.ErrAuthFailed) {
			t.Fatalf("tampered WAL %s: Open err=%v want ErrAuthFailed", tamperedWAL, err)
		}
	})
}

func flipByteInOccupiedValueLogFrame(t testing.TB, rootDir string) string {
	t.Helper()
	var target string
	var raw []byte
	var recEnd int
	err := filepath.WalkDir(rootDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() || isLockFileName(d.Name()) || target != "" {
			return walkErr
		}
		rel, err := filepath.Rel(rootDir, path)
		if err != nil {
			return err
		}
		slashRel := filepath.ToSlash(rel)
		if !strings.Contains(slashRel, "/value_vlog/") && !strings.HasPrefix(slashRel, "value_vlog/") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if hasOccupiedEncryptedFrame("value_vlog", data) {
			valLen := int(binary.LittleEndian.Uint32(data[16:20]))
			target = path
			raw = data
			recEnd = valuelog.HeaderSize + valLen
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%s): %v", rootDir, err)
	}
	if target == "" {
		t.Fatalf("no occupied encrypted value_vlog frame found under %s", rootDir)
	}
	// Flip the final byte of the occupied encrypted frame's AEAD tag and
	// recompute the outer record CRC32 so AEAD authentication catches the tamper.
	raw[recEnd-1] ^= 0x55
	binary.LittleEndian.PutUint32(raw[0:4], crc.Checksum(raw[4:recEnd]))
	if err := os.WriteFile(target, raw, 0o644); err != nil {
		t.Fatalf("WriteFile(%s): %v", target, err)
	}
	return target
}

func flipByteInOccupiedWALFrame(t testing.TB, rootDir string) string {
	t.Helper()
	var target string
	var raw []byte
	var frameLen int
	err := filepath.WalkDir(rootDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() || isLockFileName(d.Name()) || target != "" {
			return walkErr
		}
		rel, err := filepath.Rel(rootDir, path)
		if err != nil {
			return err
		}
		slashRel := filepath.ToSlash(rel)
		if !strings.Contains(slashRel, "/wal/") && !strings.HasPrefix(slashRel, "wal/") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if hasOccupiedEncryptedFrame("wal", data) {
			lengthField := binary.LittleEndian.Uint32(data[0:4])
			target = path
			raw = data
			frameLen = int(lengthField & walSegmentLenMask)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%s): %v", rootDir, err)
	}
	if target == "" {
		t.Fatalf("no occupied encrypted WAL frame found under %s", rootDir)
	}
	// Flip the final byte of the occupied encrypted frame's AEAD tag and
	// recompute the outer WAL segment CRC32 so AEAD authentication catches the tamper.
	raw[walStreamSegmentHeaderSize+frameLen-1] ^= 0xA5
	binary.LittleEndian.PutUint32(raw[4:8], crc.Checksum(raw[walStreamSegmentHeaderSize:walStreamSegmentHeaderSize+frameLen]))
	if err := os.WriteFile(target, raw, 0o644); err != nil {
		t.Fatalf("WriteFile(%s): %v", target, err)
	}
	return target
}

func copyEncDir(t testing.TB, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		// Skip lock files (e.g. LOCK, command-wal-journal-owner.lock) which are
		// exclusively locked by the open DB on Windows.
		if isLockFileName(d.Name()) {
			return nil
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
	if err != nil {
		t.Fatalf("copyEncDir(%s -> %s): %v", src, dst, err)
	}
}

func runEncryptedConcurrentRaceChaos(t *testing.T, seed int64, workers, opsPerWorker int) {
	t.Helper()
	registerEncryptionGoLeakCheck(t)

	dir := t.TempDir()
	ring := newEncryptionTestKeyRing(t, 9, 0x7E)
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.EncryptionKeyRing = ring
	opts.FlushThreshold = 32 << 10
	opts.MemtableShards = 2
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.ForcePointers = true
	opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
	opts.ValueLog.BlockCodec = treedb.ValueLogBlockLZ4
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open(race-enc): %v", err)
	}
	t.Cleanup(func() {
		if db != nil {
			_ = db.Close()
		}
	})

	// Disjoint per-worker keyspaces so we can assert exact post-chaos model parity.
	workerModels := make([]*storagefuzz.Model, workers)
	for w := 0; w < workers; w++ {
		workerModels[w] = storagefuzz.NewModel()
	}

	var firstErr atomic.Value
	recordErr := func(err error) {
		if err != nil {
			firstErr.CompareAndSwap(nil, err)
		}
	}

	var wg sync.WaitGroup
	stopReaders := make(chan struct{})

	// Concurrent snapshot + iterator reader goroutines.
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				snap := db.AcquireSnapshot()
				if snap == nil {
					recordErr(fmt.Errorf("reader %d: AcquireSnapshot returned nil", rid))
					return
				}
				it, err := snap.Iterator(nil, nil)
				if err != nil {
					_ = snap.Close()
					recordErr(fmt.Errorf("reader %d: Iterator: %v", rid, err))
					return
				}
				for it.Valid() {
					_ = it.Key()
					_ = it.Value()
					it.Next()
				}
				if err := it.Error(); err != nil {
					_ = it.Close()
					_ = snap.Close()
					recordErr(fmt.Errorf("reader %d: Iterator.Error: %v", rid, err))
					return
				}
				_ = it.Close()
				_ = snap.Close()
			}
		}(r)
	}

	// Concurrent encrypted writer goroutines.
	var writerWG sync.WaitGroup
	for w := 0; w < workers; w++ {
		writerWG.Add(1)
		go func(wid int) {
			defer writerWG.Done()
			rng := rand.New(rand.NewSource(seed + int64(wid)*1009))
			m := workerModels[wid]
			for step := 0; step < opsPerWorker; step++ {
				k := []byte(fmt.Sprintf("w%02d/k%03d", wid, rng.Intn(16)))
				switch step % 5 {
				case 0, 1:
					v := storagefuzz.ValueDesc{
						Class:   storagefuzz.ValVLogMedium,
						Pattern: storagefuzz.ValuePattern((wid + step) % 3),
						Seed:    uint16((int(seed) + wid*97 + step) & 0xffff),
						Length:  uint32(128 + (step%6)*128),
					}.Materialize()
					var err error
					if step%2 == 0 {
						err = db.Set(k, v)
					} else {
						err = db.SetSync(k, v)
					}
					if err != nil {
						recordErr(fmt.Errorf("worker %d step %d Set: %v", wid, step, err))
						return
					}
					m.Set(k, v)
				case 2:
					b := db.NewBatch()
					k2 := []byte(fmt.Sprintf("w%02d/k%03d", wid, (rng.Intn(16)+1)%16))
					v1 := []byte("enc-batch-inline-" + strconv.Itoa(step))
					v2 := bytes.Repeat([]byte(fmt.Sprintf("enc-batch-vlog-%d-%d-", wid, step)), 16)
					if err := b.Set(k, v1); err != nil {
						_ = b.Close()
						recordErr(err)
						return
					}
					if err := b.Set(k2, v2); err != nil {
						_ = b.Close()
						recordErr(err)
						return
					}
					if err := b.Write(); err != nil {
						_ = b.Close()
						recordErr(err)
						return
					}
					_ = b.Close()
					m.Set(k, v1)
					m.Set(k2, v2)
				case 3:
					if err := db.Delete(k); err != nil {
						recordErr(fmt.Errorf("worker %d step %d Delete: %v", wid, step, err))
						return
					}
					m.Delete(k)
				case 4:
					if wid == 0 {
						if err := db.Checkpoint(); err != nil {
							recordErr(fmt.Errorf("worker %d step %d Checkpoint: %v", wid, step, err))
							return
						}
					} else {
						if _, err := db.Get(k); err != nil && !errors.Is(err, treedb.ErrKeyNotFound) {
							recordErr(fmt.Errorf("worker %d step %d Get: %v", wid, step, err))
							return
						}
					}
				}
			}
		}(w)
	}

	writerWG.Wait()
	close(stopReaders)
	wg.Wait()

	if v := firstErr.Load(); v != nil {
		t.Fatalf("concurrent encrypted race chaos error: %v", v)
	}

	combined := storagefuzz.NewModel()
	for _, wm := range workerModels {
		for _, kv := range wm.Range(nil, nil) {
			combined.Set(kv.Key, kv.Value)
		}
	}

	if err := combined.EqualMap(dumpDBMap(t, db)); err != nil {
		t.Fatalf("live post-chaos parity mismatch: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("post-chaos Close: %v", err)
	}
	db = nil

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("post-chaos Reopen: %v", err)
	}
	t.Cleanup(func() {
		if reopened != nil {
			_ = reopened.Close()
		}
	})
	if err := combined.EqualMap(dumpDBMap(t, reopened)); err != nil {
		t.Fatalf("reopen post-chaos parity mismatch: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("post-chaos reopened Close: %v", err)
	}
	reopened = nil
}
