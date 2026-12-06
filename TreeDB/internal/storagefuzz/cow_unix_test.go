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
	envCOWKillDir     = "TREEDB_STORAGEFUZZ_COW_KILL_DIR"
	envCOWKillProfile = "TREEDB_STORAGEFUZZ_COW_KILL_PROFILE"
	envCOWKillMode    = "TREEDB_STORAGEFUZZ_COW_KILL_MEMMODE"
	envCOWKillLanes   = "TREEDB_STORAGEFUZZ_COW_KILL_LANES"
	envCOWKillProgHex = "TREEDB_STORAGEFUZZ_COW_KILL_PROG_HEX"
	envCOWKillKind    = "TREEDB_STORAGEFUZZ_COW_KILL_KIND"
	envCOWKillTarget  = "TREEDB_STORAGEFUZZ_COW_KILL_TARGET"

	cowProcessKillTimeout = 90 * time.Second
)

type cowProcessKillCase struct {
	name         string
	profile      treedb.Profile
	memtableMode string
	lanes        int
	kind         string // "barrier" or "midop"
	killOpIdx    int
	prog         storagefuzz.Program
}

func buildCOWProcessKillOptions(dir string, profile treedb.Profile, memtableMode string, lanes int) treedb.Options {
	opts := treedb.OptionsFor(profile, dir)
	opts.MemtableMode = memtableMode
	opts.COWMemtableLimits = tightCOWPressureLimits()
	opts.FlushThreshold = 32 << 10
	opts.MemtableShards = 2
	opts.ValueLog.PointerThreshold = 64
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	if profile != treedb.ProfileNoWALFast {
		opts.CommandWALSegmentTargetBytes = 64 << 10
		if lanes > 0 {
			opts.JournalLanes = lanes
		}
	}
	return opts
}

func applyCOWOpToDB(db *treedb.DB, op storagefuzz.Op) (applied bool, err error) {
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

// TestCOWProcessKillHelper is the child subprocess entrypoint for COW SIGKILL
// crash tests. It is a no-op unless invoked by runCOWProcessKillCase.
func TestCOWProcessKillHelper(t *testing.T) {
	dir := os.Getenv(envCOWKillDir)
	if dir == "" {
		return
	}
	if durabilitycut.Enabled() {
		t.Fatal("durabilitycut.Enabled() must be false in COW SIGKILL child subprocess")
	}

	profile := treedb.Profile(os.Getenv(envCOWKillProfile))
	memtableMode := os.Getenv(envCOWKillMode)
	lanes, err := strconv.Atoi(os.Getenv(envCOWKillLanes))
	if err != nil {
		t.Fatalf("parse lanes: %v", err)
	}
	rawProg, err := hex.DecodeString(os.Getenv(envCOWKillProgHex))
	if err != nil {
		t.Fatalf("decode prog hex: %v", err)
	}
	prog, err := storagefuzz.DecodeProgram(rawProg)
	if err != nil {
		t.Fatalf("DecodeProgram: %v", err)
	}
	kind := os.Getenv(envCOWKillKind)
	targetIdx, _ := strconv.Atoi(os.Getenv(envCOWKillTarget))

	transcript := os.NewFile(3, "transcript")
	if transcript == nil {
		t.Fatal("missing transcript pipe on fd 3")
	}
	defer transcript.Close()

	opts := buildCOWProcessKillOptions(dir, profile, memtableMode, lanes)
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("child treedb.Open(%s/%s): %v", profile, memtableMode, err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			_ = db.Close()
		}
	})
	stats := verifyResolvedProfile(t, db, profile, "cow-kill-child")
	if got := stats["treedb.cache.memtable_mode"]; got != memtableMode {
		t.Fatalf("child treedb.cache.memtable_mode=%q want %q", got, memtableMode)
	}

	for i, op := range prog.Ops {
		if err := writeTranscriptLine(transcript, "issued %d\n", i); err != nil {
			t.Fatalf("write issued %d: %v", i, err)
		}
		if kind == "midop" && i == targetIdx {
			// Execute the idempotent target op repeatedly until SIGKILL lands.
			// Report completion on the first iteration so any completed sync or
			// checkpoint durability barrier is accurately recorded by the parent
			// oracle rather than silently elided.
			deadline := time.Now().Add(cowProcessKillTimeout)
			reportedFirst := false
			for time.Now().Before(deadline) {
				applied, err := applyCOWOpToDB(db, op)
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
		applied, err := applyCOWOpToDB(db, op)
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
			time.Sleep(cowProcessKillTimeout)
			t.Fatal("child timed out waiting for SIGKILL at barrier")
		}
	}

	if kind == "midop" {
		t.Fatalf("midop target index %d was not reached in %d-op program", targetIdx, len(prog.Ops))
	}
	if err := writeTranscriptLine(transcript, "ready\n"); err != nil {
		t.Fatalf("write ready (end): %v", err)
	}
	time.Sleep(cowProcessKillTimeout)
	t.Fatal("child timed out waiting for SIGKILL after program end")
}

func makeCOWPressureCrashProgram(seed int64) storagefuzz.Program {
	ops := make([]storagefuzz.Op, 0, 28)
	// Initial durable seed keys (empty, inline, vlog-medium).
	ops = append(ops,
		storagefuzz.Op{
			Kind:  storagefuzz.OpSetSync,
			Key:   []byte("cow/seed/empty"),
			Value: storagefuzz.ValueDesc{Class: storagefuzz.ValEmpty},
		},
		storagefuzz.Op{
			Kind: storagefuzz.OpSetSync,
			Key:  []byte("cow/seed/inline"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValInline,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    uint16(seed + 1),
				Length:  24,
			},
		},
	)

	// Pressure burst of large/medium values to cross COW generation thresholds.
	for i := 0; i < 12; i++ {
		cls := storagefuzz.ValVLogMedium
		length := uint32(4096)
		if i%3 == 0 {
			cls = storagefuzz.ValLargeLaneFanout
			length = storagefuzz.LargeLaneFanoutValueBytes
		}
		kind := storagefuzz.OpSet
		if i%4 == 0 {
			kind = storagefuzz.OpSetSync
		}
		ops = append(ops, storagefuzz.Op{
			Kind: kind,
			Key:  []byte(fmt.Sprintf("cow/burst/k%02d", i%6)),
			Value: storagefuzz.ValueDesc{
				Class:   cls,
				Pattern: storagefuzz.ValuePattern(i % 3),
				Seed:    uint16(seed + 10 + int64(i)),
				Length:  length,
			},
		})
	}

	// Atomic batch with overwrite + delete before checkpoint.
	ops = append(ops,
		storagefuzz.Op{
			Kind: storagefuzz.OpBatch,
			Sync: true,
			BatchOps: []storagefuzz.BatchOp{
				{
					Kind: storagefuzz.BatchSet,
					Key:  []byte("cow/batch/ptr1"),
					Value: storagefuzz.ValueDesc{
						Class:   storagefuzz.ValVLogMedium,
						Pattern: storagefuzz.ValPatternIncompressible,
						Seed:    uint16(seed + 50),
						Length:  2048,
					},
				},
				{
					Kind: storagefuzz.BatchDelete,
					Key:  []byte("cow/seed/inline"),
				},
			},
		},
		storagefuzz.Op{Kind: storagefuzz.OpCheckpoint},
	)

	// Post-checkpoint tail writes (mix of unsynced, 36 KiB large, and synced).
	ops = append(ops,
		storagefuzz.Op{
			Kind: storagefuzz.OpSet,
			Key:  []byte("cow/tail/large36k"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValLargeLaneFanout,
				Pattern: storagefuzz.ValPatternCompressible,
				Seed:    uint16(seed + 60),
				Length:  storagefuzz.LargeLaneFanoutValueBytes,
			},
		},
		storagefuzz.Op{
			Kind: storagefuzz.OpSetSync,
			Key:  []byte("cow/tail/sync"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogSmall,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    uint16(seed + 61),
				Length:  256,
			},
		},
		storagefuzz.Op{
			Kind: storagefuzz.OpSet,
			Key:  []byte("cow/tail/after_sync"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValPatternIncompressible,
				Seed:    uint16(seed + 62),
				Length:  2048,
			},
		},
	)

	return storagefuzz.Program{
		Version: storagefuzz.ProgramVersion,
		Ops:     ops,
	}
}

func runCOWProcessKillCase(t *testing.T, tc cowProcessKillCase) {
	t.Helper()
	if tc.kind == "midop" {
		if tc.killOpIdx < 0 || tc.killOpIdx >= len(tc.prog.Ops) {
			t.Fatalf("%s: invalid midop killOpIdx=%d for %d ops", tc.name, tc.killOpIdx, len(tc.prog.Ops))
		}
		if !isMidOpTargetable(tc.prog.Ops[tc.killOpIdx]) {
			t.Fatalf("%s: midop target op[%d]=%s does not mutate DB", tc.name, tc.killOpIdx, tc.prog.Ops[tc.killOpIdx].Kind)
		}
	}

	dir := t.TempDir()
	progBytes := storagefuzz.EncodeProgram(tc.prog)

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

	ctx, cancel := context.WithTimeout(context.Background(), cowProcessKillTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestCOWProcessKillHelper$")
	cmd.ExtraFiles = []*os.File{wPipe}
	var childOut bytes.Buffer
	cmd.Stdout = &childOut
	cmd.Stderr = &childOut
	cmd.Env = append(os.Environ(),
		envCOWKillDir+"="+dir,
		envCOWKillProfile+"="+string(tc.profile),
		envCOWKillMode+"="+tc.memtableMode,
		envCOWKillLanes+"="+strconv.Itoa(tc.lanes),
		envCOWKillProgHex+"="+hex.EncodeToString(progBytes),
		envCOWKillKind+"="+tc.kind,
		envCOWKillTarget+"="+strconv.Itoa(tc.killOpIdx),
	)

	if err := cmd.Start(); err != nil {
		_ = wPipe.Close()
		t.Fatalf("%s: start child: %v", tc.name, err)
	}
	_ = wPipe.Close()

	// Guarantee the child subprocess is reaped even if a fatal assertion triggers
	// before normal cmd.Wait().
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

	opts := buildCOWProcessKillOptions(dir, tc.profile, tc.memtableMode, tc.lanes)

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
	stats1 := verifyResolvedProfile(t, db1, tc.profile, tc.name+"/reopen1")
	if got := stats1["treedb.cache.memtable_mode"]; got != tc.memtableMode {
		t.Fatalf("%s: reopen #1 memtable_mode=%q want %q", tc.name, got, tc.memtableMode)
	}
	map1 := dumpDBMap(t, db1)
	if err := oracle.ValidateRecovered(map1, storagefuzz.RecoveryCrash); err != nil {
		t.Fatalf("%s: reopen #1 ValidateRecovered failed: %v", tc.name, err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("%s: close reopen #1: %v", tc.name, err)
	}
	db1 = nil

	// Reopen #2 on original dir (verifies double-reopen replay idempotence).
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

	// Post-recovery writes + Checkpoint + ValueLogGC + final reopen check.
	postInlineK := []byte("cow/post-crash/inline")
	postInlineV := []byte("after-cow-sigkill")
	postPtrK := []byte("cow/post-crash/ptr")
	postPtrV1 := bytes.Repeat([]byte("A"), 2048)
	postPtrV2 := bytes.Repeat([]byte("B"), 2048)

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

	if err := db2.DeleteSync([]byte("cow/seed/empty")); err != nil {
		t.Fatalf("%s: post-recovery DeleteSync: %v", tc.name, err)
	}
	postModel.Delete([]byte("cow/seed/empty"))

	if err := db2.Checkpoint(); err != nil {
		t.Fatalf("%s: post-recovery Checkpoint #2: %v", tc.name, err)
	}
	if _, err := db2.ValueLogGC(context.Background(), treedb.ValueLogGCOptions{}); err != nil {
		t.Fatalf("%s: post-recovery ValueLogGC: %v", tc.name, err)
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

func TestCOWProcessKillSmoke(t *testing.T) {
	prog1 := makeCOWPressureCrashProgram(6434101)
	prog2 := makeCOWPressureCrashProgram(6434202)
	prog3 := makeCOWPressureCrashProgram(6434303)

	// In makeCOWPressureCrashProgram:
	// idx 0..1: seed SetSync
	// idx 2..13: 12 burst writes
	// idx 14: batch Sync
	// idx 15: Checkpoint
	// idx 16: tail large36k Set
	// idx 17: tail SetSync
	// idx 18: tail after_sync Set
	cases := []cowProcessKillCase{
		{
			name:         "cow_btree/durable/barrier",
			profile:      treedb.ProfileCommandWALDurable,
			memtableMode: "cow_btree",
			lanes:        2,
			kind:         "barrier",
			killOpIdx:    17, // right after tail SetSync
			prog:         prog1,
		},
		{
			name:         "cow_btree/relaxed/midop",
			profile:      treedb.ProfileCommandWALRelaxed,
			memtableMode: "cow_btree",
			lanes:        2,
			kind:         "midop",
			killOpIdx:    16, // mid-op on 36 KiB tail after Checkpoint
			prog:         prog2,
		},
		{
			name:         "cow_btree/nowal_fast/barrier",
			profile:      treedb.ProfileNoWALFast,
			memtableMode: "cow_btree",
			lanes:        1,
			kind:         "barrier",
			killOpIdx:    15, // right after Checkpoint
			prog:         prog3,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			runCOWProcessKillCase(t, tc)
		})
	}
}

func TestCOWProcessKillStress(t *testing.T) {
	if testing.Short() || os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("skipping deep COW SIGKILL crash cycles in short/non-stress mode (set TREEDB_STORAGEFUZZ_STRESS=1)")
	}

	genCfg := storagefuzz.DefaultGenConfig()
	genCfg.MaxOps = 24
	genCfg.KeySpace = 16
	genCfg.AllowSnapshots = false
	genCfg.AllowReopen = false
	genCfg.AllowDeleteRange = false

	matrix := []struct {
		name         string
		profile      treedb.Profile
		memtableMode string
		lanes        int
	}{
		{"cow_btree/durable/lanes=4", treedb.ProfileCommandWALDurable, "cow_btree", 4},
		{"cow_btree/relaxed/lanes=4", treedb.ProfileCommandWALRelaxed, "cow_btree", 4},
		{"cow_btree/nowal_fast", treedb.ProfileNoWALFast, "cow_btree", 1},
		{"cow_ordered/durable/lanes=4", treedb.ProfileCommandWALDurable, "cow_ordered", 4},
		{"cow_ordered/relaxed/lanes=4", treedb.ProfileCommandWALRelaxed, "cow_ordered", 4},
	}

	for mIdx, m := range matrix {
		for _, kind := range []string{"barrier", "midop"} {
			seed := int64(64347000 + mIdx*100)
			if kind == "midop" {
				seed += 19
			}
			raw := storagefuzz.GenerateProgram(seed, genCfg)
			prog, err := storagefuzz.DecodeProgram(raw)
			if err != nil {
				t.Fatalf("DecodeProgram(%d): %v", seed, err)
			}
			killIdx := len(prog.Ops) / 2
			if kind == "midop" {
				found := -1
				for delta := 0; delta < len(prog.Ops); delta++ {
					if idx := killIdx + delta; idx < len(prog.Ops) && isMidOpTargetable(prog.Ops[idx]) {
						found = idx
						break
					}
					if idx := killIdx - delta; idx >= 0 && isMidOpTargetable(prog.Ops[idx]) {
						found = idx
						break
					}
				}
				if found < 0 {
					t.Fatalf("generated program for seed=%d has no targetable midop op", seed)
				}
				killIdx = found
			}
			tc := cowProcessKillCase{
				name:         fmt.Sprintf("%s/%s/seed=%d", m.name, kind, seed),
				profile:      m.profile,
				memtableMode: m.memtableMode,
				lanes:        m.lanes,
				kind:         kind,
				killOpIdx:    killIdx,
				prog:         prog,
			}
			t.Run(tc.name, func(t *testing.T) {
				runCOWProcessKillCase(t, tc)
			})
		}
	}
}
