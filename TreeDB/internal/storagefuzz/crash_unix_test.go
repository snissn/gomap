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
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
)

const (
	envKillChildDir     = "TREEDB_STORAGEFUZZ_KILL_DIR"
	envKillChildProfile = "TREEDB_STORAGEFUZZ_KILL_PROFILE"
	envKillChildLanes   = "TREEDB_STORAGEFUZZ_KILL_LANES"
	envKillChildProgHex = "TREEDB_STORAGEFUZZ_KILL_PROG_HEX"
	envKillChildMode    = "TREEDB_STORAGEFUZZ_KILL_MODE"
	envKillChildTarget  = "TREEDB_STORAGEFUZZ_KILL_TARGET"
)

type processKillCase struct {
	name      string
	profile   treedb.Profile
	lanes     int
	mode      string // "barrier" or "midop"
	killOpIdx int
	prog      storagefuzz.Program
}

func buildProcessKillOptions(dir string, profile treedb.Profile, lanes int) treedb.Options {
	// Intentionally leave DisableBackgroundPrune / production COW reclaim &
	// deferred rotation unmodified so real process death exercises production paths.
	opts := treedb.OptionsFor(profile, dir)
	opts.ValueLog.PointerThreshold = 64
	opts.IndexOuterLeavesInValueLog = true
	if profile != treedb.ProfileNoWALFast {
		opts.CommandWALSegmentTargetBytes = 64 << 10
		if lanes > 0 {
			opts.JournalLanes = lanes
		}
	}
	return opts
}

func writeTranscriptLine(f *os.File, format string, args ...any) error {
	line := fmt.Sprintf(format, args...)
	_, err := f.Write([]byte(line))
	return err
}

func applyOpToDB(db *treedb.DB, op storagefuzz.Op) error {
	switch op.Kind {
	case storagefuzz.OpSet:
		return db.Set(op.Key, op.Value.Materialize())
	case storagefuzz.OpSetSync:
		return db.SetSync(op.Key, op.Value.Materialize())
	case storagefuzz.OpDelete:
		return db.Delete(op.Key)
	case storagefuzz.OpDeleteSync:
		return db.DeleteSync(op.Key)
	case storagefuzz.OpDeleteRange:
		start, end := op.RangeBounds()
		return db.DeleteRange(start, end)
	case storagefuzz.OpBatch:
		if len(op.BatchOps) == 0 {
			return nil
		}
		b := db.NewBatch()
		defer b.Close()
		for _, sub := range op.BatchOps {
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
				return err
			}
		}
		if op.Sync {
			return b.WriteSync()
		}
		return b.Write()
	case storagefuzz.OpCheckpoint:
		return db.Checkpoint()
	default:
		return nil
	}
}

func opModelMutator(op storagefuzz.Op) (label string, mutates bool, apply func(*storagefuzz.Model)) {
	switch op.Kind {
	case storagefuzz.OpSet, storagefuzz.OpSetSync:
		k := append([]byte(nil), op.Key...)
		v := op.Value.Materialize()
		return op.Kind.String(), true, func(m *storagefuzz.Model) { m.Set(k, v) }
	case storagefuzz.OpDelete, storagefuzz.OpDeleteSync:
		k := append([]byte(nil), op.Key...)
		return op.Kind.String(), true, func(m *storagefuzz.Model) { m.Delete(k) }
	case storagefuzz.OpDeleteRange:
		s, e := op.RangeBounds()
		return op.Kind.String(), true, func(m *storagefuzz.Model) { m.DeleteRange(s, e) }
	case storagefuzz.OpBatch:
		if len(op.BatchOps) == 0 {
			return "Batch(empty)", false, nil
		}
		ops := append([]storagefuzz.BatchOp(nil), op.BatchOps...)
		label := "Batch.Write"
		if op.Sync {
			label = "Batch.WriteSync"
		}
		return label, true, func(m *storagefuzz.Model) { m.ApplyBatch(ops) }
	default:
		return op.Kind.String(), false, nil
	}
}

func isOpDurableForProfile(profile treedb.Profile, op storagefuzz.Op) bool {
	if profile == treedb.ProfileCommandWALDurable {
		return true
	}
	switch op.Kind {
	case storagefuzz.OpSetSync, storagefuzz.OpDeleteSync:
		return true
	case storagefuzz.OpBatch:
		return op.Sync
	default:
		return false
	}
}

// TestStorageProcessKillHelper is the child subprocess entrypoint for SIGKILL
// crash tests. It is a no-op unless invoked by runProcessKillCase with env gates.
func TestStorageProcessKillHelper(t *testing.T) {
	dir := os.Getenv(envKillChildDir)
	if dir == "" {
		return
	}
	if durabilitycut.Enabled() {
		t.Fatal("durabilitycut.Enabled() must be false in SIGKILL child subprocess")
	}

	profile := treedb.Profile(os.Getenv(envKillChildProfile))
	lanes, err := strconv.Atoi(os.Getenv(envKillChildLanes))
	if err != nil {
		t.Fatalf("parse lanes: %v", err)
	}
	rawProg, err := hex.DecodeString(os.Getenv(envKillChildProgHex))
	if err != nil {
		t.Fatalf("decode prog hex: %v", err)
	}
	prog, err := storagefuzz.DecodeProgram(rawProg)
	if err != nil {
		t.Fatalf("DecodeProgram: %v", err)
	}
	mode := os.Getenv(envKillChildMode)
	targetIdx, _ := strconv.Atoi(os.Getenv(envKillChildTarget))

	transcript := os.NewFile(3, "transcript")
	if transcript == nil {
		t.Fatal("missing transcript pipe on fd 3")
	}
	defer transcript.Close()

	opts := buildProcessKillOptions(dir, profile, lanes)
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("child treedb.Open(%s): %v", profile, err)
	}
	verifyResolvedProfile(t, db, profile, "kill-child")

	for i, op := range prog.Ops {
		if err := writeTranscriptLine(transcript, "issued %d\n", i); err != nil {
			t.Fatalf("write issued %d: %v", i, err)
		}
		if mode == "midop" && i == targetIdx {
			// Continuously execute the idempotent target op until SIGKILL lands
			// mid-operation; never emit acked/barrier/ready.
			deadline := time.Now().Add(30 * time.Second)
			for time.Now().Before(deadline) {
				if err := applyOpToDB(db, op); err != nil {
					t.Fatalf("child midop[%d] (%s): %v", i, op.Kind, err)
				}
			}
			t.Fatal("child timed out waiting for midop SIGKILL")
		}
		if err := applyOpToDB(db, op); err != nil {
			t.Fatalf("child op[%d] (%s): %v", i, op.Kind, err)
		}
		if op.Kind == storagefuzz.OpCheckpoint {
			if err := writeTranscriptLine(transcript, "barrier %d\n", i); err != nil {
				t.Fatalf("write barrier %d: %v", i, err)
			}
		} else {
			if err := writeTranscriptLine(transcript, "acked %d\n", i); err != nil {
				t.Fatalf("write acked %d: %v", i, err)
			}
		}
		if mode == "barrier" && i == targetIdx {
			if err := writeTranscriptLine(transcript, "ready\n"); err != nil {
				t.Fatalf("write ready: %v", err)
			}
			// Wait for SIGKILL from parent; do not close DB cleanly.
			time.Sleep(30 * time.Second)
			t.Fatal("child timed out waiting for SIGKILL at barrier")
		}
	}

	if mode == "midop" {
		t.Fatalf("midop target index %d was not reached in %d-op program", targetIdx, len(prog.Ops))
	}
	if err := writeTranscriptLine(transcript, "ready\n"); err != nil {
		t.Fatalf("write ready (end): %v", err)
	}
	time.Sleep(30 * time.Second)
	t.Fatal("child timed out waiting for SIGKILL after program end")
}

func makeCrashProgram(seed int64) storagefuzz.Program {
	ops := []storagefuzz.Op{
		{
			Kind: storagefuzz.OpSetSync,
			Key:  []byte("k/seed/empty"),
			Value: storagefuzz.ValueDesc{
				Class: storagefuzz.ValEmpty,
			},
		},
		{
			Kind: storagefuzz.OpSetSync,
			Key:  []byte("k/seed/inline"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValInline,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    uint16(seed + 1),
				Length:  24,
			},
		},
		{
			Kind: storagefuzz.OpSetSync,
			Key:  []byte("k/seed/pointer"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    uint16(seed + 2),
				Length:  2048,
			},
		},
		{
			Kind: storagefuzz.OpSet,
			Key:  []byte("k/relaxed/large36k"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValLargeLaneFanout,
				Pattern: storagefuzz.ValPatternCompressible,
				Seed:    uint16(seed + 3),
				Length:  storagefuzz.LargeLaneFanoutValueBytes,
			},
		},
		{
			Kind: storagefuzz.OpBatch,
			Sync: true,
			BatchOps: []storagefuzz.BatchOp{
				{
					Kind: storagefuzz.BatchSet,
					Key:  []byte("k/batch/ptr1"),
					Value: storagefuzz.ValueDesc{
						Class:   storagefuzz.ValVLogMedium,
						Pattern: storagefuzz.ValPatternIncompressible,
						Seed:    uint16(seed + 4),
						Length:  1536,
					},
				},
				{
					Kind: storagefuzz.BatchSet,
					Key:  []byte("k/batch/ptr2"),
					Value: storagefuzz.ValueDesc{
						Class:   storagefuzz.ValVLogMedium,
						Pattern: storagefuzz.ValPatternStructured,
						Seed:    uint16(seed + 5),
						Length:  2048,
					},
				},
				{
					Kind: storagefuzz.BatchDelete,
					Key:  []byte("k/seed/inline"),
				},
			},
		},
		{
			Kind: storagefuzz.OpCheckpoint,
		},
		{
			Kind: storagefuzz.OpSet,
			Key:  []byte("k/tail/ptr1"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    uint16(seed + 6),
				Length:  2048,
			},
		},
		{
			Kind: storagefuzz.OpSet,
			Key:  []byte("k/tail/large36k"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValLargeLaneFanout,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    uint16(seed + 7),
				Length:  storagefuzz.LargeLaneFanoutValueBytes,
			},
		},
		{
			Kind: storagefuzz.OpSetSync,
			Key:  []byte("k/tail/sync"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogSmall,
				Pattern: storagefuzz.ValPatternIncompressible,
				Seed:    uint16(seed + 8),
				Length:  256,
			},
		},
		{
			Kind: storagefuzz.OpSet,
			Key:  []byte("k/tail/after_sync"),
			Value: storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValPatternCompressible,
				Seed:    uint16(seed + 9),
				Length:  1024,
			},
		},
	}
	return storagefuzz.Program{
		Version: storagefuzz.ProgramVersion,
		Ops:     ops,
	}
}

func isMidOpTargetable(op storagefuzz.Op) bool {
	if op.Kind == storagefuzz.OpCheckpoint {
		return true
	}
	_, mutates, _ := opModelMutator(op)
	return mutates
}

func runProcessKillCase(t *testing.T, tc processKillCase) {
	t.Helper()
	if tc.mode == "midop" {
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

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestStorageProcessKillHelper$")
	cmd.ExtraFiles = []*os.File{wPipe}
	var childOut bytes.Buffer
	cmd.Stdout = &childOut
	cmd.Stderr = &childOut
	cmd.Env = append(os.Environ(),
		envKillChildDir+"="+dir,
		envKillChildProfile+"="+string(tc.profile),
		envKillChildLanes+"="+strconv.Itoa(tc.lanes),
		envKillChildProgHex+"="+hex.EncodeToString(progBytes),
		envKillChildMode+"="+tc.mode,
		envKillChildTarget+"="+strconv.Itoa(tc.killOpIdx),
	)

	if err := cmd.Start(); err != nil {
		_ = wPipe.Close()
		t.Fatalf("%s: start child: %v", tc.name, err)
	}
	// Close parent's write end immediately so EOF is observed on child death.
	_ = wPipe.Close()

	oracle := storagefuzz.NewHistoryOracle()
	issuedIdx := -1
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
			if tc.mode == "midop" && idx == tc.killOpIdx {
				// Give the child a brief window to enter its active write loop
				// so SIGKILL lands genuinely mid-operation.
				time.Sleep(2 * time.Millisecond)
				killChild()
			}
		case "acked":
			if len(parts) != 2 {
				continue
			}
			idx, convErr := strconv.Atoi(parts[1])
			if convErr != nil || idx < 0 || idx >= len(tc.prog.Ops) {
				continue
			}
			if tc.mode == "midop" && idx >= tc.killOpIdx {
				killChild()
				t.Fatalf("%s: midop child unexpectedly acked target op[%d] before SIGKILL", tc.name, idx)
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
			if tc.mode == "midop" && idx >= tc.killOpIdx {
				killChild()
				t.Fatalf("%s: midop child unexpectedly completed barrier op[%d] before SIGKILL", tc.name, idx)
			}
			oracle.RecordBarrier(fmt.Sprintf("op[%d]/Checkpoint", idx))
			if issuedIdx == idx {
				issuedIdx = -1
			}
		case "ready":
			if tc.mode == "midop" {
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
	if !killed {
		t.Fatalf("%s: child exited before SIGKILL (waitErr=%v)\nchild output:\n%s", tc.name, waitErr, childOut.String())
	}
	if tc.mode == "midop" && issuedIdx != tc.killOpIdx {
		t.Fatalf("%s: midop SIGKILL did not land while target op[%d] was in flight (issuedIdx=%d)\nchild output:\n%s", tc.name, tc.killOpIdx, issuedIdx, childOut.String())
	}
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) {
		t.Fatalf("%s: expected *exec.ExitError from SIGKILL, got %v\nchild output:\n%s", tc.name, waitErr, childOut.String())
	}
	ws, ok := exitErr.ProcessState.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("%s: expected SIGKILL wait status, got %v (signaled=%t sig=%v)", tc.name, exitErr.ProcessState, ws.Signaled(), ws.Signal())
	}

	// If child was killed with an issued write in flight, allow the prefix that includes it.
	if issuedIdx >= 0 && issuedIdx < len(tc.prog.Ops) {
		op := tc.prog.Ops[issuedIdx]
		if label, mutates, apply := opModelMutator(op); mutates {
			oracle.RecordInFlightWrite(fmt.Sprintf("inflight/op[%d]/%s", issuedIdx, label), apply)
		}
	}

	opts := buildProcessKillOptions(dir, tc.profile, tc.lanes)

	// Reopen #1 on original dir.
	db1, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: reopen #1 after SIGKILL: %v", tc.name, err)
	}
	verifyResolvedProfile(t, db1, tc.profile, tc.name+"/reopen1")
	map1 := dumpDBMap(t, db1)
	if err := oracle.ValidateRecovered(map1, storagefuzz.RecoveryCrash); err != nil {
		_ = db1.Close()
		t.Fatalf("%s: reopen #1 ValidateRecovered failed: %v", tc.name, err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("%s: close reopen #1: %v", tc.name, err)
	}

	// Reopen #2 on original dir (verifies replay idempotence).
	db2, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: reopen #2 after SIGKILL: %v", tc.name, err)
	}
	defer func() {
		if db2 != nil {
			_ = db2.Close()
		}
	}()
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
		t.Fatalf("%s: double-reopen replay idempotence mismatch: %v", tc.name, err)
	}

	// Post-crash writes + Checkpoint + ValueLogGC + final reopen check.
	postInlineK := []byte("post-crash/inline")
	postInlineV := []byte("after-sigkill-inline")
	postPtrK := []byte("post-crash/pointer")
	postPtrV1 := bytes.Repeat([]byte("P"), 2048)
	postPtrV2 := bytes.Repeat([]byte("Q"), 2048)

	if err := db2.SetSync(postInlineK, postInlineV); err != nil {
		t.Fatalf("%s: post-crash SetSync(inline): %v", tc.name, err)
	}
	postModel.Set(postInlineK, postInlineV)

	if err := db2.SetSync(postPtrK, postPtrV1); err != nil {
		t.Fatalf("%s: post-crash SetSync(ptr1): %v", tc.name, err)
	}
	if err := db2.Checkpoint(); err != nil {
		t.Fatalf("%s: post-crash Checkpoint #1: %v", tc.name, err)
	}
	if err := db2.SetSync(postPtrK, postPtrV2); err != nil {
		t.Fatalf("%s: post-crash overwrite SetSync(ptr2): %v", tc.name, err)
	}
	postModel.Set(postPtrK, postPtrV2)

	if err := db2.DeleteSync([]byte("k/seed/empty")); err != nil {
		t.Fatalf("%s: post-crash DeleteSync: %v", tc.name, err)
	}
	postModel.Delete([]byte("k/seed/empty"))

	if err := db2.Checkpoint(); err != nil {
		t.Fatalf("%s: post-crash Checkpoint #2: %v", tc.name, err)
	}
	if _, err := db2.ValueLogGC(context.Background(), treedb.ValueLogGCOptions{}); err != nil {
		t.Fatalf("%s: post-crash ValueLogGC: %v", tc.name, err)
	}
	if err := postModel.EqualMap(dumpDBMap(t, db2)); err != nil {
		t.Fatalf("%s: post-crash live map mismatch: %v", tc.name, err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("%s: close post-crash DB: %v", tc.name, err)
	}
	db2 = nil

	// Final clean reopen verification.
	finalDB, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: final reopen: %v", tc.name, err)
	}
	defer finalDB.Close()
	verifyResolvedProfile(t, finalDB, tc.profile, tc.name+"/final")
	if err := postModel.EqualMap(dumpDBMap(t, finalDB)); err != nil {
		t.Fatalf("%s: final reopen mismatch: %v", tc.name, err)
	}
}

func TestStorageProcessKillSmoke(t *testing.T) {
	cases := []processKillCase{
		{
			name:      "durable/barrier",
			profile:   treedb.ProfileCommandWALDurable,
			lanes:     1,
			mode:      "barrier",
			killOpIdx: 8, // after SetSync tail
			prog:      makeCrashProgram(101),
		},
		{
			name:      "relaxed/lanes=4/midop",
			profile:   treedb.ProfileCommandWALRelaxed,
			lanes:     4,
			mode:      "midop",
			killOpIdx: 7, // mid-op on 36 KiB tail after Checkpoint
			prog:      makeCrashProgram(202),
		},
		{
			name:      "no_wal_fast/barrier",
			profile:   treedb.ProfileNoWALFast,
			lanes:     1,
			mode:      "barrier",
			killOpIdx: 5, // right after Checkpoint
			prog:      makeCrashProgram(303),
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			runProcessKillCase(t, tc)
		})
	}
}

func TestStorageProcessKill(t *testing.T) {
	if testing.Short() || os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("skipping deep SIGKILL crash cycles in short/non-stress mode (set TREEDB_STORAGEFUZZ_STRESS=1)")
	}

	genCfg := storagefuzz.DefaultGenConfig()
	genCfg.MaxOps = 24
	genCfg.KeySpace = 16
	genCfg.AllowSnapshots = false
	genCfg.AllowReopen = false
	genCfg.AllowDeleteRange = true

	profiles := []struct {
		name    string
		profile treedb.Profile
		lanes   int
	}{
		{"durable/lanes=1", treedb.ProfileCommandWALDurable, 1},
		{"durable/lanes=4", treedb.ProfileCommandWALDurable, 4},
		{"relaxed/lanes=4", treedb.ProfileCommandWALRelaxed, 4},
		{"no_wal_fast", treedb.ProfileNoWALFast, 1},
	}

	for pIdx, prof := range profiles {
		for _, mode := range []string{"barrier", "midop"} {
			seed := int64(5000 + pIdx*100)
			if mode == "midop" {
				seed += 17
			}
			raw := storagefuzz.GenerateProgram(seed, genCfg)
			prog, err := storagefuzz.DecodeProgram(raw)
			if err != nil {
				t.Fatalf("DecodeProgram(%d): %v", seed, err)
			}
			killIdx := len(prog.Ops) / 2
			if mode == "midop" {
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
			tc := processKillCase{
				name:      fmt.Sprintf("%s/%s/seed=%d", prof.name, mode, seed),
				profile:   prof.profile,
				lanes:     prof.lanes,
				mode:      mode,
				killOpIdx: killIdx,
				prog:      prog,
			}
			t.Run(tc.name, func(t *testing.T) {
				runProcessKillCase(t, tc)
			})
		}
	}
}
