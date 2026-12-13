package commitlog

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func aheadWait(t *testing.T, j *CommandJournal, predicate func(*fixedWALAheadSlot) bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		j.mu.Lock()
		ok := predicate(j.fixedAhead)
		j.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("ahead worker did not reach the expected state")
}

func aheadFill(t *testing.T, j *CommandJournal) (CommandEnvelope, int) {
	t.Helper()
	frame := fixedWALLifecycleFrame(t, 256<<10)
	for i := 0; i < 10; i++ {
		if _, err := j.AppendCommand(frame); err != nil {
			t.Fatal(err)
		}
		if err := j.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	return frame, 10
}

func aheadRotatePressure(t *testing.T, j *CommandJournal, frame CommandEnvelope) int {
	t.Helper()
	seq := j.segmentSeq
	for i := 1; i <= 32; i++ {
		if _, err := j.AppendCommand(frame); err != nil {
			t.Fatal(err)
		}
		if err := j.Flush(); err != nil {
			t.Fatal(err)
		}
		if j.segmentSeq != seq {
			return i
		}
	}
	t.Fatal("fixture did not reach real physical pressure")
	return 0
}

func TestFixedWALAheadReadyAdoptionAndCapturedPrefix(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	for _, stable := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "stable"}[stable], func(t *testing.T) {
			dir := t.TempDir()
			j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{CaptureStableResources: stable})
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			frame, count := aheadFill(t, j)
			aheadWait(t, j, func(s *fixedWALAheadSlot) bool { return s != nil && s.ready })
			j.mu.Lock()
			reserve := j.fixedAhead.reserve
			preparedInfo, err := reserve.file.Stat()
			preparedIdentity := reserve.state.identity
			predictedCapacity := reserve.state.capacity
			j.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			oldPath := j.Path()
			oldBytes, err := os.ReadFile(oldPath)
			if err != nil {
				t.Fatal(err)
			}
			capture, err := j.CaptureSync(nil)
			if err != nil {
				t.Fatal(err)
			}
			defer capture.Release()
			// Count initializations only after readiness. Adoption must use the
			// existing reserve, not initialize/scan another full private file.
			oldWrite := fixedWALInitializeWrite
			var writes atomic.Int64
			fixedWALInitializeWrite = func(f io.WriterAt, p []byte, off int64) error { writes.Add(1); return oldWrite(f, p, off) }
			defer func() { fixedWALInitializeWrite = oldWrite }()
			count += aheadRotatePressure(t, j, frame)
			fixedWALInitializeWrite = oldWrite
			if writes.Load() != 0 {
				t.Fatal("ready adoption initialized another reserve")
			}
			currentInfo, err := j.writer.f.Stat()
			if err != nil || !os.SameFile(preparedInfo, currentInfo) || j.writer.fixed.identity != preparedIdentity || j.writer.fixed.capacity != predictedCapacity {
				t.Fatalf("adoption lost exact initialized identity: %v", err)
			}
			if filepath.Base(j.writer.f.Name()) != CommandSegmentName(0, 2) {
				t.Fatal("private diagnostic handle became authoritative")
			}
			after, err := os.ReadFile(oldPath)
			if err != nil || len(after) < int(capture.Bytes) || !bytes.Equal(oldBytes[:capture.Bytes], after[:capture.Bytes]) {
				t.Fatalf("old accepted bytes changed: %v", err)
			}
			if err = capture.Sync(); err != nil {
				t.Fatal(err)
			}
			capture.Release()
			if stable {
				rotations, e := j.TakePendingStableRotations()
				if e != nil || len(rotations) != 1 {
					t.Fatalf("pending exact rotation: count=%d err=%v", len(rotations), e)
				}
				rotation := rotations[0]
				defer rotation.Release()
				before, after := 0, 0
				e = rotation.Active.SyncThroughWithFileSyncObserver(func(file *os.File) error {
					before++
					info, e := file.Stat()
					if e != nil {
						return e
					}
					if !os.SameFile(info, preparedInfo) {
						return errors.New("active token sync lost adopted physical file")
					}
					return nil
				}, func(*os.File) error { after++; return nil })
				if e != nil || before != 1 || after != 1 {
					t.Fatalf("empty initialization incorrectly credited active content: before=%d after=%d err=%v", before, after, e)
				}
				rotation.Release()
			}
			if err = j.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := openFixedTestCommandJournal(dir, CommandJournalOptions{CaptureStableResources: stable})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if reopened.NextLSN() != uint64(count+1) {
				t.Fatalf("reopen next=%d want=%d", reopened.NextLSN(), count+1)
			}
		})
	}
}

func TestFixedWALAheadInFlightFallbackAndConcurrentClose(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	j, err := openFixedTestCommandJournal(t.TempDir(), CommandJournalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	oldSync := fixedWALInitializeSync
	entered, release := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var aheadSyncs atomic.Int64
	fixedWALInitializeSync = func(f *os.File) error {
		if strings.Contains(filepath.Base(f.Name()), fixedWALAheadPrefix) {
			aheadSyncs.Add(1)
			once.Do(func() { close(entered) })
			<-release
		}
		return oldSync(f)
	}
	defer func() { unblock(); _ = j.Close(); fixedWALInitializeSync = oldSync }()
	frame, _ := aheadFill(t, j)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never entered sync")
	}
	j.mu.Lock()
	slot := j.fixedAhead
	reserveInfo, err := slot.reserve.file.Stat()
	parentHandle := slot.reserve.parent
	j.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	rotated := make(chan error, 1)
	go func() {
		for i := 0; i < 32; i++ {
			if _, e := j.AppendCommand(frame); e != nil {
				rotated <- e
				return
			}
			if e := j.Flush(); e != nil {
				rotated <- e
				return
			}
			if j.Path() != filepath.Join(j.walDir, CommandSegmentName(0, 1)) {
				rotated <- nil
				return
			}
		}
		rotated <- errors.New("no physical rotation")
	}()
	select {
	case err = <-rotated:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		unblock()
		<-rotated
		t.Fatal("rotation waited for private sync")
	}
	j.mu.Lock()
	info, err := j.writer.f.Stat()
	if err != nil || os.SameFile(info, reserveInfo) || j.fixedAhead != slot || !slot.cancelled || slot.done {
		j.mu.Unlock()
		t.Fatal("miss did not retain one cancelled slot")
	}
	j.mu.Unlock()
	if aheadSyncs.Load() != 1 {
		t.Fatal("second ahead worker started during fallback")
	}
	closing := make(chan error, 2)
	go func() { closing <- j.Close() }()
	go func() { closing <- j.Close() }()
	select {
	case e := <-closing:
		t.Fatalf("Close escaped held worker: %v", e)
	case <-time.After(20 * time.Millisecond):
	}
	unblock()
	for i := 0; i < 2; i++ {
		select {
		case e := <-closing:
			if e != nil {
				t.Fatal(e)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("concurrent Close failed to join")
		}
	}
	if _, err = parentHandle.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("retained parent not closed: %v", err)
	}
}

func TestFixedWALAheadFailurePoisonsBeforeLSN(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	for _, partial := range []bool{false, true} {
		t.Run(map[bool]string{false: "sync", true: "partial_write"}[partial], func(t *testing.T) {
			j, err := openFixedTestCommandJournal(t.TempDir(), CommandJournalOptions{})
			if err != nil {
				t.Fatal(err)
			}
			oldWrite, oldSync := fixedWALInitializeWrite, fixedWALInitializeSync
			defer func() { _ = j.Close(); fixedWALInitializeWrite, fixedWALInitializeSync = oldWrite, oldSync }()
			if partial {
				fixedWALInitializeWrite = func(f io.WriterAt, p []byte, off int64) error {
					file, ok := f.(*os.File)
					if ok && strings.Contains(filepath.Base(file.Name()), fixedWALAheadPrefix) {
						if len(p) > 1 {
							_, _ = file.WriteAt(p[:len(p)/2], off)
						}
						return syscall.ENOSPC
					}
					return oldWrite(f, p, off)
				}
			} else {
				fixedWALInitializeSync = func(f *os.File) error {
					if strings.Contains(filepath.Base(f.Name()), fixedWALAheadPrefix) {
						return syscall.ENOSPC
					}
					return oldSync(f)
				}
			}
			// Do not race another foreground entry against asynchronous failure:
			// start exactly once using the real flushed half-capacity boundary.
			frame := fixedWALLifecycleFrame(t, 256<<10)
			for j.writer.fixed.physical-fixedWALHeaderSize < (j.writer.fixed.capacity-fixedWALHeaderSize+1)/2 {
				if _, err = j.AppendCommand(frame); err != nil {
					t.Fatal(err)
				}
				if err = j.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = j.AppendCommand(frame); err != nil {
				t.Fatal(err)
			}
			aheadWait(t, j, func(s *fixedWALAheadSlot) bool { return s != nil && s.done })
			next := j.NextLSN()
			if _, err = j.AppendCommand(fixedWALTestBarrier()); !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("append cause=%v", err)
			}
			if j.NextLSN() != next {
				t.Fatal("background failure consumed an LSN")
			}
			if err = j.Sync(); !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("sync lost sticky error: %v", err)
			}
			if err = j.Close(); !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("Close lost original error: %v", err)
			}
		})
	}
}

func TestFixedWALAheadResetConflictAndOrphan(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	for _, conflict := range []bool{false, true} {
		t.Run(map[bool]string{false: "forced_reset", true: "private_conflict"}[conflict], func(t *testing.T) {
			dir := t.TempDir()
			j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			frame, _ := aheadFill(t, j)
			aheadWait(t, j, func(s *fixedWALAheadSlot) bool { return s != nil && s.ready })
			j.mu.Lock()
			reserve := j.fixedAhead.reserve
			name := reserve.name
			preparedInfo, err := reserve.file.Stat()
			j.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			if conflict {
				// Replace only the private link. The exact initialized FD remains
				// held and may never confer custody over this foreign entry.
				if err = os.Rename(filepath.Join(dir, name), filepath.Join(dir, "retained-test-reserve")); err != nil {
					t.Fatal(err)
				}
				foreign := []byte("foreign private replacement")
				if err = os.WriteFile(filepath.Join(dir, name), foreign, 0600); err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 32; i++ {
					_, err = j.AppendCommand(frame)
					if err != nil {
						break
					}
					if err = j.Flush(); err != nil {
						break
					}
				}
				if !errors.Is(err, rootpublication.ErrResourceConflict) {
					t.Fatalf("private replacement accepted: %v", err)
				}
				got, e := os.ReadFile(filepath.Join(dir, name))
				if e != nil || !bytes.Equal(got, foreign) {
					t.Fatalf("foreign link changed: %v", e)
				}
			} else {
				if err = j.RotateActiveSegment(false); err != nil {
					t.Fatal(err)
				}
				if j.writer.fixed.capacity != fixedWALDefaultCapacity {
					t.Fatal("forced reset adopted grown prediction")
				}
				info, e := j.writer.f.Stat()
				if e != nil || os.SameFile(info, preparedInfo) {
					t.Fatal("forced reset reused ahead file")
				}
				if err = j.Close(); err != nil {
					t.Fatal(err)
				}
				if _, err = os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("unused reserve survived reset/Close: %v", err)
				}
				// Model an actual interrupted unpublished creation, not a fake
				// canonical frame. Next exclusive owner must remove it durably.
				orphan := filepath.Join(dir, fixedWALAheadPrefix+strings.Repeat("a", 32))
				if err = os.WriteFile(orphan, []byte("partial private reserve"), 0600); err != nil {
					t.Fatal(err)
				}
				reopened, e := openFixedTestCommandJournal(dir, CommandJournalOptions{})
				if e != nil {
					t.Fatal(e)
				}
				if _, e = os.Stat(orphan); !errors.Is(e, os.ErrNotExist) {
					t.Fatalf("orphan not removed: %v", e)
				}
				if e = reopened.Close(); e != nil {
					t.Fatal(e)
				}
			}
		})
	}
}

// This child exits without unwinding any private/canonical cleanup or Close.
// The real initializer and namespace operations supply every on-disk byte.
func TestFixedWALAheadCrashHelper(t *testing.T) {
	dir := os.Getenv("GOMAP_AHEAD_CRASH_DIR")
	if dir == "" {
		return
	}
	mode := os.Getenv("GOMAP_AHEAD_CRASH_MODE")
	j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{OnSegmentRotated: func(int64) {
		if mode == "installed" {
			os.Exit(73)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	frame := fixedWALLifecycleFrame(t, 256<<10)
	seed := 0
	for j.writer.fixed.physical-fixedWALHeaderSize < (j.writer.fixed.capacity-fixedWALHeaderSize+1)/2 {
		if _, err = j.AppendCommand(frame); err != nil {
			t.Fatal(err)
		}
		seed++
		if err = j.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if err = os.WriteFile(filepath.Join(dir, "accepted-prefix-count"), []byte(strconv.Itoa(seed)), 0600); err != nil {
		t.Fatal(err)
	}
	oldWrite, oldSync := fixedWALInitializeWrite, fixedWALInitializeSync
	fixedWALInitializeWrite = func(file io.WriterAt, p []byte, off int64) error {
		f, ok := file.(*os.File)
		if mode == "partial" && ok && strings.Contains(filepath.Base(f.Name()), fixedWALAheadPrefix) && off > 0 {
			if _, e := file.WriteAt(p[:min(len(p), 97)], off); e != nil {
				t.Fatal(e)
			}
			os.Exit(73)
		}
		return oldWrite(file, p, off)
	}
	fixedWALInitializeSync = func(f *os.File) error {
		if e := oldSync(f); e != nil {
			return e
		}
		if mode == "private_sync" && strings.Contains(filepath.Base(f.Name()), fixedWALAheadPrefix) {
			os.Exit(73)
		}
		return nil
	}
	var renamed atomic.Bool
	restore := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Namespace == durabilitycut.NamespaceRename && strings.HasPrefix(e.StableOldName, fixedWALAheadPrefix) {
			renamed.Store(true)
			if mode == "rename" {
				os.Exit(73)
			}
		}
		if renamed.Load() && e.Point == durabilitycut.AfterNewFileDirectorySync && mode == "directory_sync" {
			os.Exit(73)
		}
		return nil
	})
	defer restore()
	if _, err = j.AppendCommand(fixedWALTestBarrier()); err != nil {
		t.Fatal(err)
	}
	if err = j.Flush(); err != nil {
		t.Fatal(err)
	}
	aheadWait(t, j, func(s *fixedWALAheadSlot) bool { return s != nil && s.ready })
	if mode == "ready" {
		os.Exit(73)
	}
	aheadRotatePressure(t, j, frame)
	t.Fatal("did not reach selected actual crash cut")
}

func TestFixedWALAheadCrashRecovery(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	for _, mode := range []string{"partial", "private_sync", "ready", "rename", "directory_sync", "installed"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestFixedWALAheadCrashHelper$")
			cmd.Env = append(os.Environ(), "GOMAP_AHEAD_CRASH_DIR="+dir, "GOMAP_AHEAD_CRASH_MODE="+mode)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 73 {
				t.Fatalf("helper: %v\n%s", err, output)
			}
			seedBytes, err := os.ReadFile(filepath.Join(dir, "accepted-prefix-count"))
			if err != nil {
				t.Fatal(err)
			}
			seed, err := strconv.Atoi(string(seedBytes))
			if err != nil {
				t.Fatal(err)
			}
			reopened, err := openFixedTestCommandJournal(dir, CommandJournalOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			paths, err := filepath.Glob(filepath.Join(dir, "commit-l0-*.log"))
			if err != nil {
				t.Fatal(err)
			}
			next := uint64(1)
			for _, path := range paths {
				frames, e := ScanCommandFramesV2(path, Options{})
				if e != nil {
					t.Fatal(e)
				}
				for _, frame := range frames {
					if frame.LSN != next {
						t.Fatalf("lost/reordered accepted prefix: got=%d want=%d", frame.LSN, next)
					}
					next++
				}
			}
			if next <= uint64(seed) || reopened.NextLSN() != next {
				t.Fatalf("reopen frontier=%d replay_next=%d seed=%d", reopened.NextLSN(), next, seed)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range entries {
				if isFixedWALAheadName(entry.Name()) {
					t.Fatal("exclusive reopen retained private orphan")
				}
			}
			if _, err = reopened.AppendCommand(fixedWALTestBarrier()); err != nil {
				t.Fatal(err)
			}
			if err = reopened.Sync(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFixedWALAheadOrphanMultiplicityAndForeignLink(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	for _, foreign := range []bool{false, true} {
		t.Run(map[bool]string{false: "multiplicity", true: "symlink"}[foreign], func(t *testing.T) {
			dir := t.TempDir()
			name := filepath.Join(dir, fixedWALAheadPrefix+strings.Repeat("a", 32))
			if foreign {
				target := filepath.Join(t.TempDir(), "foreign")
				if err := os.WriteFile(target, []byte("unrelated"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, name); err != nil {
					t.Fatal(err)
				}
			} else {
				for _, suffix := range []string{strings.Repeat("a", 32), strings.Repeat("b", 32)} {
					if err := os.WriteFile(filepath.Join(dir, fixedWALAheadPrefix+suffix), []byte("partial"), 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
			if j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{}); err == nil {
				_ = j.Close()
				t.Fatal("unsafe orphan set accepted")
			}
			if _, err := os.Lstat(name); err != nil {
				t.Fatalf("unowned orphan entry removed: %v", err)
			}
		})
	}
}

func TestFixedWALAheadAfterSyncFailureRetainsCause(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	j, err := openFixedTestCommandJournal(t.TempDir(), CommandJournalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	restore := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Point == durabilitycut.AfterDependencyFileSync && strings.HasPrefix(filepath.Base(e.Path), fixedWALAheadPrefix) {
			if e.StablePath == nil {
				return errors.New("ahead sync observation lost actual retained file")
			}
			return syscall.EIO
		}
		return nil
	})
	defer func() { _ = j.Close(); restore() }()
	frame := fixedWALLifecycleFrame(t, 256<<10)
	for j.writer.fixed.physical-fixedWALHeaderSize < (j.writer.fixed.capacity-fixedWALHeaderSize+1)/2 {
		if _, err = j.AppendCommand(frame); err != nil {
			t.Fatal(err)
		}
		if err = j.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = j.AppendCommand(fixedWALTestBarrier()); err != nil {
		t.Fatal(err)
	}
	aheadWait(t, j, func(s *fixedWALAheadSlot) bool { return s != nil && s.done })
	next := j.NextLSN()
	if _, err = j.AppendCommand(fixedWALTestBarrier()); !errors.Is(err, syscall.EIO) {
		t.Fatalf("AFTER-sync failure lost: %v", err)
	}
	if j.NextLSN() != next {
		t.Fatal("AFTER-sync failure consumed LSN")
	}
	if err = j.Close(); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Close cause=%v", err)
	}
}

func TestFixedWALAheadRepeatedUnusedResourceRelease(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	j, err := openFixedTestCommandJournal(t.TempDir(), CommandJournalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	for cycle := 0; cycle < 3; cycle++ {
		aheadFill(t, j)
		aheadWait(t, j, func(s *fixedWALAheadSlot) bool { return s != nil && s.ready })
		j.mu.Lock()
		generation := j.fixedAhead.generation
		file, parent := j.fixedAhead.reserve.file, j.fixedAhead.reserve.parent
		name := j.fixedAhead.reserve.name
		j.mu.Unlock()
		if generation != uint64(cycle+1) {
			t.Fatalf("unexpected extra worker: generation=%d cycle=%d", generation, cycle)
		}
		if err = j.RotateActiveSegment(false); err != nil {
			t.Fatal(err)
		}
		aheadWait(t, j, func(s *fixedWALAheadSlot) bool { return s == nil || s.done })
		if _, err = file.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("unused reserve descriptor survived join: %v", err)
		}
		if _, err = parent.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("unused parent duplicate survived join: %v", err)
		}
		if _, err = os.Stat(filepath.Join(j.walDir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unused reserve survived: %v", err)
		}
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFixedWALAheadRelaxedEarlierOccupancyThreshold(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	for _, capBytes := range []int64{4 << 20, 8 << 20, 16 << 20, 32 << 20} {
		dur := fixedWALAheadOccupancyThreshold(capBytes)
		rel := fixedWALAheadRelaxedOccupancyThreshold(capBytes)
		if rel <= 0 || rel >= dur {
			t.Fatalf("capacity=%d: relaxed threshold=%d must be strictly in (0, durable=%d)", capBytes, rel, dur)
		}
	}

	// Durable writes must keep the existing 50% threshold on 4 MiB containers
	// so foreground fsync workloads do not trigger premature ahead reserves.
	t.Run("durable_keeps_default_threshold", func(t *testing.T) {
		j, err := openFixedTestCommandJournal(t.TempDir(), CommandJournalOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		val := bytes.Repeat([]byte("d"), 64<<10)
		key := []byte("durable-ahead-key")
		relThresh := fixedWALAheadRelaxedOccupancyThreshold(j.writer.fixed.capacity)
		durThresh := fixedWALAheadOccupancyThreshold(j.writer.fixed.capacity)
		for j.writer.fixed.physical-fixedWALHeaderSize <= relThresh {
			if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityDurable, 0, RawKVOpSet, key, val, 0, true, false, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
		if j.writer.fixed.physical-fixedWALHeaderSize >= durThresh {
			t.Fatalf("test setup overshot durable threshold: occupied=%d dur=%d", j.writer.fixed.physical-fixedWALHeaderSize, durThresh)
		}
		j.mu.Lock()
		ahead := j.fixedAhead
		j.mu.Unlock()
		if ahead != nil {
			t.Fatalf("durable writes started ahead reserve early at occupied=%d (< durable threshold %d)", j.writer.fixed.physical-fixedWALHeaderSize, durThresh)
		}
	})

	// Relaxed writes must trigger ahead preparation at 25% on 4 MiB and 12.5%
	// on pressure-grown >=8 MiB containers while staying idle below threshold.
	t.Run("relaxed_triggers_earlier_on_4m_and_8m", func(t *testing.T) {
		j, err := openFixedTestCommandJournal(t.TempDir(), CommandJournalOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()
		val := bytes.Repeat([]byte("r"), 32<<10)
		key := []byte("relaxed-ahead-key")
		cap4M := j.writer.fixed.capacity
		rel4M := fixedWALAheadRelaxedOccupancyThreshold(cap4M)
		dur4M := fixedWALAheadOccupancyThreshold(cap4M)

		// Single small append well below 25% must not start ahead reserve.
		if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, key, val, 0, true, false, nil, nil); err != nil {
			t.Fatal(err)
		}
		j.mu.Lock()
		if j.fixedAhead != nil {
			j.mu.Unlock()
			t.Fatal("relaxed write started ahead reserve below 25% threshold on 4 MiB container")
		}
		j.mu.Unlock()

		// Crossing 25% (while still <50%) must start ahead reserve on 4 MiB.
		for j.writer.fixed.physical-fixedWALHeaderSize < rel4M {
			if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, key, val, 0, true, false, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
		if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, key, val, 0, true, false, nil, nil); err != nil {
			t.Fatal(err)
		}
		if occupied := j.writer.fixed.physical - fixedWALHeaderSize; occupied >= dur4M {
			t.Fatalf("expected ahead start below durable 4 MiB threshold: occupied=%d dur=%d", occupied, dur4M)
		}
		aheadWait(t, j, func(s *fixedWALAheadSlot) bool { return s != nil && s.ready })

		// Pressure-rotate into the 8 MiB container and verify 12.5% trigger.
		seq := j.segmentSeq
		for j.segmentSeq == seq {
			if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, key, val, 0, true, false, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
		cap8M := j.writer.fixed.capacity
		if cap8M < 8<<20 {
			t.Fatalf("expected >=8 MiB pressure successor, got %d", cap8M)
		}
		rel8M := fixedWALAheadRelaxedOccupancyThreshold(cap8M)
		dur8M := fixedWALAheadOccupancyThreshold(cap8M)
		j.mu.Lock()
		if j.fixedAhead != nil {
			j.mu.Unlock()
			t.Fatal("relaxed write started ahead reserve immediately after rotation (<12.5%)")
		}
		j.mu.Unlock()
		for j.writer.fixed.physical-fixedWALHeaderSize < rel8M {
			if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, key, val, 0, true, false, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
		if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(CommandDurabilityRelaxed, 0, RawKVOpSet, key, val, 0, true, false, nil, nil); err != nil {
			t.Fatal(err)
		}
		if occupied := j.writer.fixed.physical - fixedWALHeaderSize; occupied >= dur8M {
			t.Fatalf("expected ahead start well below durable 8 MiB threshold: occupied=%d dur=%d", occupied, dur8M)
		}
		aheadWait(t, j, func(s *fixedWALAheadSlot) bool { return s != nil && s.ready })
	})
}

// TestFixedWALAheadDurableBulk53MiBPacing verifies that a ~53 MB (~50.7 MiB)
// durable bulk stream (>=96 KiB frames) under production medium policy steps
// directly past tiny intermediate containers and does not spuriously trigger a
// wasted 64 MiB ahead-reserve at 12.5% occupancy on a >=32 MiB segment, while
// still starting the next 64 MiB ahead-reserve once occupancy reaches 75%.
func TestFixedWALAheadDurableBulk53MiBPacing(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	j, err := OpenCommandJournal(t.TempDir(), CommandJournalOptions{
		SegmentTargetBytes: 64 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.writer.fixed == nil {
		t.Skip("TempDir is on a memory filesystem")
	}

	frame := fixedWALLifecycleFrame(t, 133<<10)
	// 390 * ~136 KiB ≈ 53.1 MB (~50.7 MiB), matching the 1M-doc durable bulk
	// command WAL volume.
	const targetFrames = 390
	for i := 0; i < targetFrames; i++ {
		if _, err := j.AppendCommand(frame); err != nil {
			t.Fatalf("append frame %d: %v", i, err)
		}
		if (i+1)%8 == 0 || i == targetFrames-1 {
			if err := j.Sync(); err != nil {
				t.Fatalf("sync at frame %d: %v", i, err)
			}
		}
	}

	j.mu.Lock()
	stats := j.writer.fixedRotation.snapshot()
	capBytes := j.writer.fixed.capacity
	occupied := j.writer.fixed.physical - fixedWALHeaderSize
	ahead := j.fixedAhead
	durThresh := fixedWALAheadOccupancyThreshold(capBytes)
	j.mu.Unlock()

	if stats.AheadStartedBytes > 96<<20 {
		t.Fatalf("durable bulk ~53 MB stream over-allocated ahead-reserve bytes: started=%d bytes=%d (%.1f MiB) want <= 96 MiB",
			stats.AheadStarted, stats.AheadStartedBytes, float64(stats.AheadStartedBytes)/(1<<20))
	}
	if capBytes < 64<<20 {
		t.Fatalf("expected active container to reach 64 MiB, got %d", capBytes)
	}
	if occupied < durThresh && ahead != nil {
		t.Fatalf("spurious ahead-reserve started at %.1f%% occupancy (occupied=%d < threshold=%d, planned=%d)",
			100*float64(occupied)/float64(capBytes-fixedWALHeaderSize), occupied, durThresh, ahead.plannedCapacity)
	}

	// Crossing 75% occupancy on the 64 MiB container must still start the next
	// 64 MiB ahead-reserve so steady-state bulk streams complete ahead of rotation.
	for i := 0; i < 64; i++ {
		j.mu.Lock()
		occ := j.writer.fixed.physical - fixedWALHeaderSize
		hasAhead := j.fixedAhead != nil
		j.mu.Unlock()
		if hasAhead && occ >= durThresh {
			break
		}
		if _, err := j.AppendCommand(frame); err != nil {
			t.Fatalf("extra append %d: %v", i, err)
		}
		if err := j.Sync(); err != nil {
			t.Fatalf("extra sync %d: %v", i, err)
		}
	}
	aheadWait(t, j, func(s *fixedWALAheadSlot) bool { return s != nil && s.ready })
	j.mu.Lock()
	planned := j.fixedAhead.plannedCapacity
	j.mu.Unlock()
	if planned != fixedWALDefaultPhysicalBudget {
		t.Fatalf("ahead plannedCapacity=%d want %d", planned, fixedWALDefaultPhysicalBudget)
	}
}
