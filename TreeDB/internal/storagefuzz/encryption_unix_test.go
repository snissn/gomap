//go:build linux || darwin

package storagefuzz_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/caching"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
)

const (
	envEncKillDir     = "TREEDB_STORAGEFUZZ_ENC_KILL_DIR"
	envEncKillProfile = "TREEDB_STORAGEFUZZ_ENC_KILL_PROFILE"
	envEncKillMode    = "TREEDB_STORAGEFUZZ_ENC_KILL_MEMMODE"
	envEncKillCodec   = "TREEDB_STORAGEFUZZ_ENC_KILL_CODEC"
	envEncKillKeyID   = "TREEDB_STORAGEFUZZ_ENC_KILL_KEYID"
	envEncKillKeySeed = "TREEDB_STORAGEFUZZ_ENC_KILL_KEYSEED"
	envEncKillProgHex = "TREEDB_STORAGEFUZZ_ENC_KILL_PROG_HEX"
	envEncKillKind    = "TREEDB_STORAGEFUZZ_ENC_KILL_KIND"
	envEncKillTarget  = "TREEDB_STORAGEFUZZ_ENC_KILL_TARGET"

	encProcessKillTimeout = 90 * time.Second
)

type encProcessKillCase struct {
	name         string
	profile      treedb.Profile
	memtableMode string
	codecName    string // "off", "snappy", "lz4", "zstd"
	keyID        uint32
	keySeed      byte
	kind         string // "barrier" or "midop"
	killOpIdx    int
	prog         storagefuzz.Program
}

func buildEncProcessKillOptions(t testing.TB, dir string, profile treedb.Profile, memtableMode, codecName string, keyID uint32, keySeed byte) treedb.Options {
	t.Helper()
	opts := treedb.OptionsFor(profile, dir)
	opts.EncryptionKeyRing = newEncryptionTestKeyRing(t, keyID, keySeed)
	if memtableMode != "" {
		opts.MemtableMode = memtableMode
		if memtableMode == "cow_btree" {
			opts.COWMemtableLimits = tightCOWPressureLimits()
		}
	}
	opts.FlushThreshold = 32 << 10
	opts.MemtableShards = 2
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.ForcePointers = true
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	switch codecName {
	case "snappy":
		opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockSnappy
	case "lz4":
		opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockLZ4
	case "zstd":
		opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockZSTD
	default:
		opts.ValueLog.Compression = treedb.ValueLogCompressionOff
	}
	return opts
}

func applyEncOpToDB(db *treedb.DB, op storagefuzz.Op) (applied bool, err error) {
	switch op.Kind {
	case storagefuzz.OpSet:
		return true, db.Set(op.Key, op.Value.Materialize())
	case storagefuzz.OpSetSync:
		return true, db.SetSync(op.Key, op.Value.Materialize())
	case storagefuzz.OpDelete:
		return true, db.Delete(op.Key)
	case storagefuzz.OpDeleteSync:
		return true, db.DeleteSync(op.Key)
	case storagefuzz.OpDeleteRange:
		start, end := op.RangeBounds()
		err := db.DeleteRange(start, end)
		if errors.Is(err, caching.ErrCOWUnsupported) || errors.Is(err, treedb.ErrBatchDeleteRangeTooLarge) {
			return false, nil
		}
		return err == nil, err
	case storagefuzz.OpBatch:
		if len(op.BatchOps) == 0 {
			return false, nil
		}
		b := db.NewBatch()
		defer b.Close()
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
					return false, nil
				}
				return false, subErr
			}
		}
		var wErr error
		if op.Sync {
			wErr = b.WriteSync()
		} else {
			wErr = b.Write()
		}
		if errors.Is(wErr, caching.ErrCOWUnsupported) || errors.Is(wErr, treedb.ErrBatchDeleteRangeTooLarge) {
			return false, nil
		}
		return wErr == nil, wErr
	case storagefuzz.OpCheckpoint:
		return true, db.Checkpoint()
	default:
		return false, nil
	}
}

// TestStorageEncryptionProcessKillHelper is the child subprocess entrypoint for
// encrypted SIGKILL crash tests. It is a no-op unless invoked by runEncProcessKillCase.
func TestStorageEncryptionProcessKillHelper(t *testing.T) {
	dir := os.Getenv(envEncKillDir)
	if dir == "" {
		return
	}
	if durabilitycut.Enabled() {
		t.Fatal("durabilitycut.Enabled() must be false in encrypted SIGKILL child subprocess")
	}

	profile := treedb.Profile(os.Getenv(envEncKillProfile))
	memtableMode := os.Getenv(envEncKillMode)
	codecName := os.Getenv(envEncKillCodec)
	keyID64, err := strconv.ParseUint(os.Getenv(envEncKillKeyID), 10, 32)
	if err != nil {
		t.Fatalf("parse keyID: %v", err)
	}
	keySeed64, err := strconv.ParseUint(os.Getenv(envEncKillKeySeed), 10, 8)
	if err != nil {
		t.Fatalf("parse keySeed: %v", err)
	}
	rawProg, err := hex.DecodeString(os.Getenv(envEncKillProgHex))
	if err != nil {
		t.Fatalf("decode prog hex: %v", err)
	}
	prog, err := storagefuzz.DecodeProgram(rawProg)
	if err != nil {
		t.Fatalf("DecodeProgram: %v", err)
	}
	kind := os.Getenv(envEncKillKind)
	targetIdx, _ := strconv.Atoi(os.Getenv(envEncKillTarget))

	transcript := os.NewFile(3, "transcript")
	if transcript == nil {
		t.Fatal("missing transcript pipe on fd 3")
	}
	defer transcript.Close()

	opts := buildEncProcessKillOptions(t, dir, profile, memtableMode, codecName, uint32(keyID64), byte(keySeed64))
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("child treedb.Open(%s/%s): %v", profile, codecName, err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			_ = db.Close()
		}
	})
	verifyResolvedProfile(t, db, profile, "enc-kill-child")

	for i, op := range prog.Ops {
		if err := writeTranscriptLine(transcript, "issued %d\n", i); err != nil {
			t.Fatalf("write issued %d: %v", i, err)
		}
		if kind == "midop" && i == targetIdx {
			deadline := time.Now().Add(encProcessKillTimeout)
			reportedFirst := false
			for time.Now().Before(deadline) {
				applied, err := applyEncOpToDB(db, op)
				if err != nil {
					t.Fatalf("child midop[%d] (%s): %v", i, op.Kind, err)
				}
				if !reportedFirst {
					reportedFirst = true
					if !applied {
						if err := writeTranscriptLine(transcript, "skipped %d\n", i); err != nil {
							t.Fatalf("write midop skipped %d: %v", i, err)
						}
					} else if op.Kind == storagefuzz.OpCheckpoint {
						if err := writeTranscriptLine(transcript, "barrier %d\n", i); err != nil {
							t.Fatalf("write midop barrier %d: %v", i, err)
						}
					} else {
						if err := writeTranscriptLine(transcript, "acked %d\n", i); err != nil {
							t.Fatalf("write midop acked %d: %v", i, err)
						}
					}
				}
			}
			t.Fatal("child timed out waiting for midop SIGKILL")
		}
		applied, err := applyEncOpToDB(db, op)
		if err != nil {
			t.Fatalf("child op[%d] (%s): %v", i, op.Kind, err)
		}
		if !applied {
			if err := writeTranscriptLine(transcript, "skipped %d\n", i); err != nil {
				t.Fatalf("write skipped %d: %v", i, err)
			}
		} else if op.Kind == storagefuzz.OpCheckpoint {
			if err := writeTranscriptLine(transcript, "barrier %d\n", i); err != nil {
				t.Fatalf("write barrier %d: %v", i, err)
			}
		} else {
			if err := writeTranscriptLine(transcript, "acked %d\n", i); err != nil {
				t.Fatalf("write acked %d: %v", i, err)
			}
		}
		if kind == "barrier" && i == targetIdx {
			if err := writeTranscriptLine(transcript, "ready\n"); err != nil {
				t.Fatalf("write ready: %v", err)
			}
			time.Sleep(encProcessKillTimeout)
			t.Fatal("child timed out waiting for SIGKILL at barrier")
		}
	}

	if kind == "midop" || kind == "barrier" {
		t.Fatalf("%s target index %d was not reached in %d-op program", kind, targetIdx, len(prog.Ops))
	}
	if err := writeTranscriptLine(transcript, "ready\n"); err != nil {
		t.Fatalf("write ready (end): %v", err)
	}
	time.Sleep(encProcessKillTimeout)
	t.Fatal("child timed out waiting for SIGKILL after program end")
}

func makeEncCrashProgram(seed int64) storagefuzz.Program {
	ops := make([]storagefuzz.Op, 0, 24)
	// Initial durable seed keys across empty, inline, and value-log sizes.
	ops = append(ops,
		storagefuzz.Op{
			Kind:  storagefuzz.OpSetSync,
			Key:   []byte("enc/seed/empty"),
			Value: storagefuzz.ValueDesc{Class: storagefuzz.ValEmpty},
		},
		storagefuzz.Op{
			Kind:  storagefuzz.OpSetSync,
			Key:   []byte("enc/seed/inline"),
			Value: storagefuzz.ValueDesc{Class: storagefuzz.ValInline, Pattern: storagefuzz.ValPatternStructured, Seed: uint16(seed + 1), Length: 24},
		},
		storagefuzz.Op{
			Kind:  storagefuzz.OpSetSync,
			Key:   []byte("enc/seed/vlog"),
			Value: storagefuzz.ValueDesc{Class: storagefuzz.ValVLogMedium, Pattern: storagefuzz.ValPatternCompressible, Seed: uint16(seed + 2), Length: 1536},
		},
		storagefuzz.Op{Kind: storagefuzz.OpCheckpoint},
	)

	// Unsynced + synced writes and atomic batches creating encrypted WAL + value_vlog traffic.
	for i := 0; i < 6; i++ {
		k := []byte(fmt.Sprintf("enc/work/%02d", i))
		kind := storagefuzz.OpSet
		if i%2 == 0 {
			kind = storagefuzz.OpSetSync
		}
		ops = append(ops, storagefuzz.Op{
			Kind: kind,
			Key:  k,
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValuePattern(i % 3),
				Seed:    uint16((int(seed) + 100 + i) & 0xffff),
				Length:  uint32(768 + (i%4)*512),
			},
		})
	}

	// Atomic batch with both Set and Delete.
	ops = append(ops, storagefuzz.Op{
		Kind: storagefuzz.OpBatch,
		Sync: true,
		BatchOps: []storagefuzz.BatchOp{
			{
				Kind:  storagefuzz.BatchSet,
				Key:   []byte("enc/batch/k1"),
				Value: storagefuzz.ValueDesc{Class: storagefuzz.ValVLogMedium, Pattern: storagefuzz.ValPatternIncompressible, Seed: uint16(seed + 201), Length: 1024},
			},
			{
				Kind: storagefuzz.BatchDelete,
				Key:  []byte("enc/work/01"),
			},
		},
	})

	// Index 11: mid-program Checkpoint barrier.
	ops = append(ops, storagefuzz.Op{Kind: storagefuzz.OpCheckpoint})

	// Post-checkpoint writes (target for midop SIGKILL and trailing barrier).
	for i := 0; i < 4; i++ {
		ops = append(ops, storagefuzz.Op{
			Kind: storagefuzz.OpSetSync,
			Key:  []byte(fmt.Sprintf("enc/tail/%02d", i)),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValuePattern((i + 1) % 3),
				Seed:    uint16((int(seed) + 300 + i) & 0xffff),
				Length:  1024,
			},
		})
	}
	return storagefuzz.Program{Version: storagefuzz.ProgramVersion, Ops: ops}
}

func runEncProcessKillCase(t *testing.T, tc encProcessKillCase) {
	t.Helper()
	dir := t.TempDir()

	rawProg := storagefuzz.EncodeProgram(tc.prog)
	ctx, cancel := context.WithTimeout(context.Background(), encProcessKillTimeout)
	defer cancel()

	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatalf("%s: os.Pipe: %v", tc.name, err)
	}
	defer rPipe.Close()

	exe, err := os.Executable()
	if err != nil {
		_ = wPipe.Close()
		t.Fatalf("%s: os.Executable: %v", tc.name, err)
	}

	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestStorageEncryptionProcessKillHelper$", "-test.count=1")
	cmd.ExtraFiles = []*os.File{wPipe}
	cmd.Env = append(os.Environ(),
		envEncKillDir+"="+dir,
		envEncKillProfile+"="+string(tc.profile),
		envEncKillMode+"="+tc.memtableMode,
		envEncKillCodec+"="+tc.codecName,
		envEncKillKeyID+"="+strconv.FormatUint(uint64(tc.keyID), 10),
		envEncKillKeySeed+"="+strconv.FormatUint(uint64(tc.keySeed), 10),
		envEncKillProgHex+"="+hex.EncodeToString(rawProg),
		envEncKillKind+"="+tc.kind,
		envEncKillTarget+"="+strconv.Itoa(tc.killOpIdx),
	)
	var childOut bytes.Buffer
	cmd.Stdout = &childOut
	cmd.Stderr = &childOut

	if err := cmd.Start(); err != nil {
		_ = wPipe.Close()
		t.Fatalf("%s: start child: %v", tc.name, err)
	}
	_ = wPipe.Close()

	waited := false
	t.Cleanup(func() {
		if !waited && cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			waited = true
		}
	})

	oracle := storagefuzz.NewHistoryOracle()
	issuedIdx := -1
	sawMidOpTarget := false
	killed := false
	killChild := func() {
		if killed {
			return
		}
		killed = true
		if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Errorf("%s: SIGKILL child: %v", tc.name, err)
		}
	}

	scanner := bufio.NewScanner(rPipe)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts := strings.Fields(line)
		switch parts[0] {
		case "issued":
			if len(parts) != 2 {
				continue
			}
			idx, convErr := strconv.Atoi(parts[1])
			if convErr != nil {
				continue
			}
			issuedIdx = idx
			if tc.kind == "midop" && idx == tc.killOpIdx {
				sawMidOpTarget = true
				time.Sleep(2 * time.Millisecond)
				killChild()
			}
		case "skipped":
			if len(parts) != 2 {
				continue
			}
			idx, convErr := strconv.Atoi(parts[1])
			if convErr == nil {
				if issuedIdx == idx {
					issuedIdx = -1
				}
				if tc.kind == "midop" && idx == tc.killOpIdx {
					sawMidOpTarget = false
				}
			}
		case "acked":
			if len(parts) != 2 {
				continue
			}
			idx, convErr := strconv.Atoi(parts[1])
			if convErr != nil || idx < 0 || idx >= len(tc.prog.Ops) {
				continue
			}
			if tc.kind == "midop" && idx > tc.killOpIdx {
				killChild()
				t.Fatalf("%s: midop child unexpectedly acked op[%d] past target op[%d]", tc.name, idx, tc.killOpIdx)
			}
			op := tc.prog.Ops[idx]
			if label, mutates, apply := opModelMutator(op); mutates {
				oracle.RecordWrite(fmt.Sprintf("op[%d]/%s", idx, label), isOpDurableForProfile(tc.profile, op), apply)
			}
			if issuedIdx == idx {
				issuedIdx = -1
			}
		case "barrier":
			if len(parts) != 2 {
				continue
			}
			idx, convErr := strconv.Atoi(parts[1])
			if convErr != nil {
				continue
			}
			if tc.kind == "midop" && idx > tc.killOpIdx {
				killChild()
				t.Fatalf("%s: midop child unexpectedly completed barrier op[%d] past target op[%d]", tc.name, idx, tc.killOpIdx)
			}
			oracle.RecordBarrier(fmt.Sprintf("op[%d]/Checkpoint", idx))
			if issuedIdx == idx {
				issuedIdx = -1
			}
		case "ready":
			if tc.kind == "midop" {
				killChild()
				t.Fatalf("%s: midop child unexpectedly reached ready before SIGKILL", tc.name)
			}
			killChild()
		}
	}
	if scanErr := scanner.Err(); scanErr != nil {
		t.Fatalf("%s: transcript scan error: %v", tc.name, scanErr)
	}

	waitErr := cmd.Wait()
	waited = true
	if !killed {
		t.Fatalf("%s: child exited before SIGKILL (waitErr=%v)\nchild output:\n%s", tc.name, waitErr, childOut.String())
	}
	if tc.kind == "midop" && !sawMidOpTarget {
		t.Fatalf("%s: midop SIGKILL did not reach target op[%d] (issuedIdx=%d)\nchild output:\n%s", tc.name, tc.killOpIdx, issuedIdx, childOut.String())
	}
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) {
		t.Fatalf("%s: expected *exec.ExitError from SIGKILL, got %v\nchild output:\n%s", tc.name, waitErr, childOut.String())
	}
	ws, ok := exitErr.ProcessState.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("%s: expected SIGKILL wait status, got %v (signaled=%t sig=%v)", tc.name, exitErr.ProcessState, ws.Signaled(), ws.Signal())
	}

	if issuedIdx >= 0 && issuedIdx < len(tc.prog.Ops) {
		op := tc.prog.Ops[issuedIdx]
		if label, mutates, apply := opModelMutator(op); mutates {
			oracle.RecordInFlightWrite(fmt.Sprintf("inflight/op[%d]/%s", issuedIdx, label), apply)
		}
	}

	opts := buildEncProcessKillOptions(t, dir, tc.profile, tc.memtableMode, tc.codecName, tc.keyID, tc.keySeed)

	// Reopen #1 on original dir.
	db1, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: reopen #1 after SIGKILL: %v", tc.name, err)
	}
	t.Cleanup(func() {
		if db1 != nil {
			_ = db1.Close()
		}
	})
	verifyResolvedProfile(t, db1, tc.profile, tc.name+"/reopen1")
	map1 := dumpDBMap(t, db1)
	if err := oracle.ValidateRecovered(map1, storagefuzz.RecoveryCrash); err != nil {
		t.Fatalf("%s: reopen #1 ValidateRecovered failed: %v", tc.name, err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("%s: close reopen #1: %v", tc.name, err)
	}
	db1 = nil

	// Reopen #2 on original dir (verifies double-reopen idempotence).
	db2, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: reopen #2 after SIGKILL: %v", tc.name, err)
	}
	t.Cleanup(func() {
		if db2 != nil {
			_ = db2.Close()
		}
	})
	verifyResolvedProfile(t, db2, tc.profile, tc.name+"/reopen2")
	map2 := dumpDBMap(t, db2)
	if err := oracle.ValidateRecovered(map2, storagefuzz.RecoveryCrash); err != nil {
		t.Fatalf("%s: reopen #2 ValidateRecovered failed: %v", tc.name, err)
	}
	postModel := storagefuzz.NewModel()
	for k, v := range map1 {
		postModel.Set([]byte(k), v)
	}
	if err := postModel.EqualMap(map2); err != nil {
		t.Fatalf("%s: double-reopen idempotence mismatch: %v", tc.name, err)
	}

	// Post-recovery encrypted writes + Checkpoint + ValueLogGC + final reopen parity.
	postInlineK := []byte("enc/post-crash/inline")
	postInlineV := []byte("after-enc-sigkill")
	postPtrK := []byte("enc/post-crash/ptr")
	postPtrV1 := bytes.Repeat([]byte("ENC-POST-CRASH-V1-"), 128)
	postPtrV2 := bytes.Repeat([]byte("ENC-POST-CRASH-V2-"), 128)

	if err := db2.SetSync(postInlineK, postInlineV); err != nil {
		t.Fatalf("%s: post-recovery SetSync(inline): %v", tc.name, err)
	}
	postModel.Set(postInlineK, postInlineV)

	if err := db2.SetSync(postPtrK, postPtrV1); err != nil {
		t.Fatalf("%s: post-recovery SetSync(ptr1): %v", tc.name, err)
	}
	if err := db2.Checkpoint(); err != nil {
		t.Fatalf("%s: post-recovery Checkpoint #1: %v", tc.name, err)
	}
	if err := db2.SetSync(postPtrK, postPtrV2); err != nil {
		t.Fatalf("%s: post-recovery overwrite SetSync(ptr2): %v", tc.name, err)
	}
	postModel.Set(postPtrK, postPtrV2)

	if err := db2.DeleteSync([]byte("enc/seed/empty")); err != nil {
		t.Fatalf("%s: post-recovery DeleteSync: %v", tc.name, err)
	}
	postModel.Delete([]byte("enc/seed/empty"))

	if err := db2.Checkpoint(); err != nil {
		t.Fatalf("%s: post-recovery Checkpoint #2: %v", tc.name, err)
	}
	gcStats, err := db2.ValueLogGC(context.Background(), treedb.ValueLogGCOptions{})
	if err != nil {
		t.Fatalf("%s: post-recovery ValueLogGC: %v", tc.name, err)
	}
	if gcStats.SegmentsTotal == 0 {
		t.Fatalf("%s: post-recovery ValueLogGC scanned 0 segments (stats=%+v)", tc.name, gcStats)
	}
	if err := postModel.EqualMap(dumpDBMap(t, db2)); err != nil {
		t.Fatalf("%s: post-recovery live map mismatch: %v", tc.name, err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("%s: close post-recovery DB: %v", tc.name, err)
	}
	db2 = nil

	// Final clean reopen verification.
	finalDB, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: final reopen: %v", tc.name, err)
	}
	t.Cleanup(func() {
		if finalDB != nil {
			_ = finalDB.Close()
		}
	})
	verifyResolvedProfile(t, finalDB, tc.profile, tc.name+"/final")
	if err := postModel.EqualMap(dumpDBMap(t, finalDB)); err != nil {
		t.Fatalf("%s: final reopen mismatch: %v", tc.name, err)
	}
	if err := finalDB.Close(); err != nil {
		t.Fatalf("%s: final reopen Close: %v", tc.name, err)
	}
	finalDB = nil
}

func TestStorageEncryptionProcessKillSmoke(t *testing.T) {
	prog1 := makeEncCrashProgram(6439401)
	prog2 := makeEncCrashProgram(6439402)
	prog3 := makeEncCrashProgram(6439403)

	cases := []encProcessKillCase{
		{
			name:      "durable_lz4_barrier",
			profile:   treedb.ProfileCommandWALDurable,
			codecName: "lz4",
			keyID:     1,
			keySeed:   0x21,
			kind:      "barrier",
			killOpIdx: 11, // mid-program Checkpoint
			prog:      prog1,
		},
		{
			name:      "relaxed_off_midop",
			profile:   treedb.ProfileCommandWALRelaxed,
			codecName: "off",
			keyID:     2,
			keySeed:   0x43,
			kind:      "midop",
			killOpIdx: 13, // post-checkpoint SetSync
			prog:      prog2,
		},
		{
			name:      "nowal_snappy_barrier",
			profile:   treedb.ProfileNoWALFast,
			codecName: "snappy",
			keyID:     3,
			keySeed:   0x65,
			kind:      "barrier",
			killOpIdx: 11,
			prog:      prog3,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			runEncProcessKillCase(t, tc)
		})
	}
}

func TestStorageEncryptionProcessKillStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run encrypted process-kill stress suite")
	}

	cases := []encProcessKillCase{
		{
			name:      "durable_off_midop",
			profile:   treedb.ProfileCommandWALDurable,
			codecName: "off",
			keyID:     10,
			keySeed:   0x11,
			kind:      "midop",
			killOpIdx: 12,
			prog:      makeEncCrashProgram(6439501),
		},
		{
			name:      "durable_zstd_barrier",
			profile:   treedb.ProfileCommandWALDurable,
			codecName: "zstd",
			keyID:     11,
			keySeed:   0x22,
			kind:      "barrier",
			killOpIdx: 11,
			prog:      makeEncCrashProgram(6439502),
		},
		{
			name:      "relaxed_snappy_barrier",
			profile:   treedb.ProfileCommandWALRelaxed,
			codecName: "snappy",
			keyID:     12,
			keySeed:   0x33,
			kind:      "barrier",
			killOpIdx: 11,
			prog:      makeEncCrashProgram(6439503),
		},
		{
			name:      "nowal_lz4_midop",
			profile:   treedb.ProfileNoWALFast,
			codecName: "lz4",
			keyID:     13,
			keySeed:   0x44,
			kind:      "midop",
			killOpIdx: 13,
			prog:      makeEncCrashProgram(6439504),
		},
		{
			name:         "durable_cow_btree_zstd_barrier",
			profile:      treedb.ProfileCommandWALDurable,
			memtableMode: "cow_btree",
			codecName:    "zstd",
			keyID:        14,
			keySeed:      0x55,
			kind:         "barrier",
			killOpIdx:    11,
			prog:         makeEncCrashProgram(6439505),
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			runEncProcessKillCase(t, tc)
		})
	}
}
