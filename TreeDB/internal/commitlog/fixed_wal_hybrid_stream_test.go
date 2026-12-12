package commitlog

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestFixedWALBulkStreamPolicy(t *testing.T) {
	smallCur := &fixedWAL{capacity: fixedWALDefaultCapacity, maxIncoming: 4 << 10}
	bulkCur := &fixedWAL{capacity: fixedWALDefaultCapacity, maxIncoming: fixedWALBulkStreamMinIncoming}

	// Forced/checkpoint rotations always return to a fixed container.
	for _, relaxed := range []bool{false, true} {
		for _, cur := range []*fixedWAL{nil, smallCur, bulkCur} {
			for _, incoming := range []int64{0, 4 << 10, fixedWALBulkStreamMinIncoming, 1 << 20} {
				if fixedWALBulkStreamSuccessor(cur, fixedWALForcedRotation, incoming, relaxed) {
					t.Fatalf("forced rotation selected bulk stream (relaxed=%v cur=%+v incoming=%d)", relaxed, cur, incoming)
				}
			}
		}
	}

	// Small frames on pressure/logical rotations stay on fixed containers.
	for _, relaxed := range []bool{false, true} {
		for _, reason := range []fixedWALRotationReason{fixedWALPressureRotation, fixedWALLogicalRotation} {
			if fixedWALBulkStreamSuccessor(smallCur, reason, 4<<10, relaxed) {
				t.Fatalf("small frame relaxed=%v reason=%d selected bulk stream", relaxed, reason)
			}
			if fixedWALBulkStreamSuccessor(nil, reason, 4<<10, relaxed) {
				t.Fatalf("small frame from stream relaxed=%v reason=%d selected bulk stream", relaxed, reason)
			}
		}
	}

	// Durable bulk frames (relaxed == false) whose required container fits
	// fixedWALDefaultPhysicalBudget stay on pre-initialized fixed containers to
	// preserve data-only fdatasync without ext4 jbd2 overhead; oversized atomic
	// frames above the physical budget fall back to stream.
	for _, reason := range []fixedWALRotationReason{fixedWALPressureRotation, fixedWALLogicalRotation} {
		if fixedWALBulkStreamSuccessor(smallCur, reason, fixedWALBulkStreamMinIncoming, false) {
			t.Fatalf("durable bulk incoming reason=%d unexpectedly selected bulk stream", reason)
		}
		if fixedWALBulkStreamSuccessor(bulkCur, reason, 128, false) {
			t.Fatalf("durable interleaved barrier after bulk reason=%d unexpectedly selected bulk stream", reason)
		}
		if fixedWALBulkStreamSuccessor(nil, reason, fixedWALBulkStreamMinIncoming, false) {
			t.Fatalf("durable bulk logical rotation from stream reason=%d unexpectedly selected bulk stream", reason)
		}
		if !fixedWALBulkStreamSuccessor(smallCur, reason, fixedWALDefaultPhysicalBudget+1, false) {
			t.Fatalf("oversized durable frame above physical budget reason=%d did not fall back to bulk stream", reason)
		}
	}

	// Relaxed bulk frames (relaxed == true, >= fixedWALBulkStreamMinIncoming),
	// or tiny barrier frames following bulk frames in the same container, select
	// stream on pressure and logical rotations.
	for _, reason := range []fixedWALRotationReason{fixedWALPressureRotation, fixedWALLogicalRotation} {
		if !fixedWALBulkStreamSuccessor(smallCur, reason, fixedWALBulkStreamMinIncoming, true) {
			t.Fatalf("relaxed bulk incoming reason=%d did not select bulk stream", reason)
		}
		if !fixedWALBulkStreamSuccessor(bulkCur, reason, 128, true) {
			t.Fatalf("relaxed interleaved barrier after bulk reason=%d did not select bulk stream", reason)
		}
		if !fixedWALBulkStreamSuccessor(nil, reason, fixedWALBulkStreamMinIncoming, true) {
			t.Fatalf("relaxed bulk logical rotation from stream reason=%d did not stay stream", reason)
		}
	}
}

func TestProductionHybridFixedToStreamRotationAndReopen(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	for _, stable := range []bool{false, true} {
		name := "ordinary"
		if stable {
			name = "stable"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			opts := CommandJournalOptions{
				SegmentTargetBytes:     6 << 20,
				CaptureStableResources: stable,
			}
			j, err := OpenCommandJournal(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()

			probe, probeErr := walFilesystemType(j.writer.f)
			if probeErr == nil && walMemoryFilesystem(probe) {
				t.Skip("TempDir is on a memory filesystem")
			}
			if j.writer.fixed == nil || j.writer.fixed.capacity != fixedWALDefaultCapacity {
				t.Fatalf("initial container=%+v fixed=%+v; want 4 MiB fixed", j.writer.containerSelection, j.writer.fixed)
			}

			bulkFrame := fixedWALLifecycleFrame(t, 1<<20)
			bulkFrame.Version = CommandFrameVersionV2
			bulkFrame.DurabilityClass = CommandDurabilityRelaxed
			var accepted uint64
			appendAndSync := func(frame CommandEnvelope) {
				t.Helper()
				lsn, err := j.AppendCommand(frame)
				if err != nil {
					t.Fatal(err)
				}
				accepted++
				if lsn != accepted {
					t.Fatalf("LSN=%d want %d", lsn, accepted)
				}
				if err := j.Sync(); err != nil {
					t.Fatal(err)
				}
				if stable {
					fixedWALDrainRotations(t, j)
				}
			}

			// First append fits in initial 4 MiB fixed container.
			appendAndSync(bulkFrame)
			if j.writer.fixed == nil {
				t.Fatalf("first 1 MiB frame unexpectedly rotated away from fixed container")
			}
			heldFixed, err := j.CaptureSync(nil)
			if err != nil {
				t.Fatal(err)
			}
			defer heldFixed.Release()
			if !heldFixed.active.dataOnlySync {
				t.Fatalf("held capture on fixed container lost dataOnlySync")
			}

			// Fill past initial 4 MiB fixed container -> pressure rotation to stream.
			firstPath := j.Path()
			for i := 0; j.Path() == firstPath && i < 8; i++ {
				appendAndSync(bulkFrame)
			}
			if j.Path() == firstPath {
				t.Fatalf("bulk appends did not rotate past initial 4 MiB fixed container")
			}
			if j.writer.fixed != nil || j.writer.containerSelection.reason != "bulk_pressure_stream" {
				t.Fatalf("post-pressure container=%+v fixed=%v; want bulk_pressure_stream", j.writer.containerSelection, j.writer.fixed != nil)
			}
			if !j.CanShareFixedWriter() {
				t.Fatalf("bulk_pressure_stream lost CanShareFixedWriter eligibility")
			}
			if ok, err := j.HasDurablePrefixWriter(); err != nil || !ok {
				t.Fatalf("HasDurablePrefixWriter=(%v, %v); want (true, nil)", ok, err)
			}
			if fixed, err := j.HasFixedWriter(); err != nil || fixed {
				t.Fatalf("HasFixedWriter=(%v, %v); want (false, nil)", fixed, err)
			}
			if err := heldFixed.Sync(); err != nil {
				t.Fatalf("sync held fixed capture after stream rotation: %v", err)
			}
			heldFixed.Release()

			stats := j.WriterDurabilityStats().FixedRotation
			if stats.AheadStarted != 0 || stats.AheadWaits != 0 || stats.SyncReserves != 0 {
				t.Fatalf("bulk pressure rotation unexpectedly prepared fixed reserves: %+v", stats)
			}

			heldStream, err := j.CaptureSync(nil)
			if err != nil {
				t.Fatal(err)
			}
			defer heldStream.Release()
			if heldStream.active.dataOnlySync {
				t.Fatalf("stream capture unexpectedly used dataOnlySync")
			}
			if err := heldStream.Sync(); err != nil {
				t.Fatalf("sync stream capture: %v", err)
			}
			heldStream.Release()

			// Cross SegmentTargetBytes (6 MiB) with bulk frames -> stay on stream.
			streamPath := j.Path()
			for i := 0; j.Path() == streamPath && i < 10; i++ {
				appendAndSync(bulkFrame)
			}
			if j.Path() == streamPath {
				t.Fatalf("bulk appends did not cross SegmentTargetBytes on stream segment")
			}
			if j.writer.fixed != nil || j.writer.containerSelection.reason != "bulk_pressure_stream" {
				t.Fatalf("post-logical bulk container=%+v fixed=%v; want bulk_pressure_stream", j.writer.containerSelection, j.writer.fixed != nil)
			}

			// Forced/checkpoint rotation returns to a fresh 4 MiB fixed container.
			if stable {
				rot, err := j.RotateActiveSegmentWithStableResources(true)
				if err != nil {
					t.Fatal(err)
				}
				rot.Release()
			} else if err := j.RotateActiveSegment(true); err != nil {
				t.Fatal(err)
			}
			if j.writer.fixed == nil || j.writer.fixed.capacity != fixedWALDefaultCapacity {
				t.Fatalf("post-checkpoint container=%+v fixed=%+v; want 4 MiB fixed", j.writer.containerSelection, j.writer.fixed)
			}

			// Small OLTP frames stay on the restored 4 MiB fixed container.
			appendAndSync(fixedWALTestBarrier())
			if j.writer.fixed == nil {
				t.Fatalf("small frame after checkpoint left fixed container")
			}
			if err := j.Close(); err != nil {
				t.Fatal(err)
			}

			// Verify heterogeneous [fixed, stream, stream, fixed] segments all
			// decode cleanly in order and reopen restores exact NextLSN.
			segments, err := commandJournalSegments(dir, "")
			if err != nil {
				t.Fatal(err)
			}
			if len(segments) != 4 {
				t.Fatalf("segments=%d want 4: %v", len(segments), segments)
			}
			var gotLSNs []uint64
			for idx, seg := range segments {
				f, err := os.Open(seg.path)
				if err != nil {
					t.Fatal(err)
				}
				isFixed, err := HasFixedWALMagic(f)
				_ = f.Close()
				if err != nil {
					t.Fatal(err)
				}
				wantFixed := idx == 0 || idx == 3
				if isFixed != wantFixed {
					t.Fatalf("segment[%d] (%s) fixed=%v want %v", idx, filepath.Base(seg.path), isFixed, wantFixed)
				}
				r, err := NewReader(seg.path)
				if err != nil {
					t.Fatalf("NewReader(%s): %v", seg.path, err)
				}
				for {
					env, err := r.ReadCommandFrameV2()
					if err != nil {
						if errors.Is(err, io.EOF) {
							break
						}
						t.Fatalf("ReadCommandFrameV2(%s): %v", seg.path, err)
					}
					gotLSNs = append(gotLSNs, env.LSN)
				}
				if err := r.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if uint64(len(gotLSNs)) != accepted {
				t.Fatalf("recovered %d frames want %d", len(gotLSNs), accepted)
			}
			for i, lsn := range gotLSNs {
				if lsn != uint64(i+1) {
					t.Fatalf("recovered LSN[%d]=%d want %d", i, lsn, i+1)
				}
			}

			reopened, err := OpenCommandJournal(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if reopened.NextLSN() != accepted+1 {
				t.Fatalf("reopened NextLSN=%d want %d", reopened.NextLSN(), accepted+1)
			}
			if reopened.writer.fixed == nil {
				t.Fatalf("reopened active segment should preserve existing fixed container")
			}
		})
	}
}

func TestProductionHybridSmallFramesStayFixed(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	dir := t.TempDir()
	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes:     64 << 10,
		CaptureStableResources: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	probe, probeErr := walFilesystemType(j.writer.f)
	if probeErr == nil && walMemoryFilesystem(probe) {
		t.Skip("TempDir is on a memory filesystem")
	}
	firstPath := j.Path()
	smallFrame := fixedWALLifecycleFrame(t, 4<<10)
	for i := 0; j.Path() == firstPath && i < 32; i++ {
		if _, err := j.AppendCommand(smallFrame); err != nil {
			t.Fatal(err)
		}
		if err := j.Sync(); err != nil {
			t.Fatal(err)
		}
		fixedWALDrainRotations(t, j)
	}
	if j.Path() == firstPath {
		t.Fatalf("small frames did not rotate across 64 KiB target")
	}
	if j.writer.fixed == nil {
		t.Fatalf("small frames rotated to stream (%+v); want fixed", j.writer.containerSelection)
	}
}

func TestProductionHybridCancelsStaleAheadOnBulkFrame(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	dir := t.TempDir()
	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		CaptureStableResources: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	probe, probeErr := walFilesystemType(j.writer.f)
	if probeErr == nil && walMemoryFilesystem(probe) {
		t.Skip("TempDir is on a memory filesystem")
	}

	// Fill >50% of the initial 4 MiB fixed container with sub-threshold frames
	// so a background fixed ahead reserve starts.
	medFrame := fixedWALLifecycleFrame(t, 16<<10)
	var accepted uint64
	for j.writer.fixed != nil && j.writer.fixed.physical-fixedWALHeaderSize < fixedWALAheadOccupancyThreshold(j.writer.fixed.capacity) {
		if _, err := j.AppendCommand(medFrame); err != nil {
			t.Fatal(err)
		}
		accepted++
		if err := j.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	// Trigger ahead start.
	if _, err := j.AppendCommand(medFrame); err != nil {
		t.Fatal(err)
	}
	accepted++
	if err := j.Flush(); err != nil {
		t.Fatal(err)
	}

	// Now append a relaxed bulk frame large enough to force pressure rotation to stream.
	bulkFrame := fixedWALLifecycleFrame(t, 2<<20)
	bulkFrame.Version = CommandFrameVersionV2
	bulkFrame.DurabilityClass = CommandDurabilityRelaxed
	if _, err := j.AppendCommand(bulkFrame); err != nil {
		t.Fatal(err)
	}
	accepted++
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	fixedWALDrainRotations(t, j)

	if j.writer.fixed != nil || j.writer.containerSelection.reason != "bulk_pressure_stream" {
		t.Fatalf("expected bulk_pressure_stream after relaxed bulk frame, got selection=%+v fixed=%v", j.writer.containerSelection, j.writer.fixed != nil)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify no orphaned .wal-ahead-* reserve remains in dir after Close.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if isFixedWALAheadName(entry.Name()) {
			t.Fatalf("orphaned ahead reserve left behind: %s", entry.Name())
		}
	}

	reopened, err := OpenCommandJournal(dir, CommandJournalOptions{CaptureStableResources: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.NextLSN() != accepted+1 {
		t.Fatalf("reopened NextLSN=%d want %d", reopened.NextLSN(), accepted+1)
	}
}

func TestProductionDurableBulkStaysFixedWithAheadAdoption(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	dir := t.TempDir()
	opts := CommandJournalOptions{
		SegmentTargetBytes:     64 << 20,
		CaptureStableResources: true,
	}
	j, err := OpenCommandJournal(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	probe, probeErr := walFilesystemType(j.writer.f)
	if probeErr == nil && walMemoryFilesystem(probe) {
		t.Skip("TempDir is on a memory filesystem")
	}
	if j.writer.fixed == nil || j.writer.fixed.capacity != fixedWALDefaultCapacity {
		t.Fatalf("initial container=%+v fixed=%+v; want 4 MiB fixed", j.writer.containerSelection, j.writer.fixed)
	}

	bulkFrame := fixedWALLifecycleFrame(t, 512<<10)
	bulkFrame.Version = CommandFrameVersionV2
	bulkFrame.DurabilityClass = CommandDurabilityDurable
	var accepted uint64
	appendDurable := func() {
		t.Helper()
		lsn, err := j.AppendCommand(bulkFrame)
		if err != nil {
			t.Fatal(err)
		}
		accepted++
		if lsn != accepted {
			t.Fatalf("LSN=%d want %d", lsn, accepted)
		}
		if err := j.Sync(); err != nil {
			t.Fatal(err)
		}
		fixedWALDrainRotations(t, j)
	}

	// First durable bulk append on the initial 4 MiB fixed container should
	// immediately kick off an async ahead reserve for the stepped successor.
	appendDurable()
	aheadWait(t, j, func(s *fixedWALAheadSlot) bool { return s != nil && s.ready })

	firstPath := j.Path()
	for i := 0; j.Path() == firstPath && i < 12; i++ {
		appendDurable()
	}
	if j.Path() == firstPath {
		t.Fatalf("durable bulk appends did not rotate past initial 4 MiB fixed container")
	}
	if j.writer.fixed == nil || j.writer.fixed.capacity <= fixedWALDefaultCapacity {
		t.Fatalf("expected stepped fixed container after durable bulk pressure rotation, got fixed=%+v selection=%+v", j.writer.fixed, j.writer.containerSelection)
	}
	held, err := j.CaptureSync(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	if !held.active.dataOnlySync {
		t.Fatalf("durable bulk stepped fixed container lost dataOnlySync")
	}
	if err := held.Sync(); err != nil {
		t.Fatal(err)
	}
	held.Release()

	stats := j.WriterDurabilityStats().FixedRotation
	if stats.AheadStarted == 0 || stats.AheadClaims == 0 {
		t.Fatalf("expected durable bulk rotation to start and adopt ahead reserve, got %+v", stats)
	}

	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenCommandJournal(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.NextLSN() != accepted+1 {
		t.Fatalf("reopened NextLSN=%d want %d", reopened.NextLSN(), accepted+1)
	}
	if reopened.writer.fixed == nil {
		t.Fatalf("reopened active segment lost fixed container")
	}
}
