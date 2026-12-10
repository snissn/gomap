package db

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestCommandWALOpen_CleanCloseAndReopenSkipsScan(t *testing.T) {
	// Not t.Parallel(): asserts global valuelog.RIDWatermarkScannedSegments delta.
	dir := t.TempDir()
	opts := Options{
		Dir:        dir,
		CommandWAL: true,
	}

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(1): %v", err)
	}
	payload := bytes.Repeat([]byte("v"), 512)
	ptrs, err := d.AppendValueLogValues([][]byte{payload, payload, payload})
	if err != nil {
		t.Fatalf("AppendValueLogValues: %v", err)
	}
	if len(ptrs) != 3 {
		t.Fatalf("expected 3 ptrs, got %d", len(ptrs))
	}
	b := d.NewBatch().(*Batch)
	for i, ptr := range ptrs {
		if err := b.SetPointer([]byte(fmt.Sprintf("k-%02d", i)), ptr); err != nil {
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Batch.Close: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if _, err := os.Stat(valuelog.RIDWatermarkPath(dir)); err != nil {
		t.Fatalf("expected vlog_rid_watermark.json after Checkpoint: %v", err)
	}
	if _, err := os.Stat(filepath.Join(ValueLogDirPath(dir), valuelog.RIDWatermarkFileName)); !os.IsNotExist(err) {
		t.Fatalf("watermark file must not be placed inside value_vlog/: err=%v", err)
	}

	app1, ok := d.currentValueLogAppender().(*replayInlineAppender)
	if !ok || app1 == nil {
		t.Fatalf("expected *replayInlineAppender on CommandWAL DB")
	}
	app1.mu.Lock()
	nextRIDBeforeClose := app1.nextRID
	app1.mu.Unlock()
	if nextRIDBeforeClose <= 3 {
		t.Fatalf("expected nextRID > 3 after 3 appends, got %d", nextRIDBeforeClose)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	scannedBefore := valuelog.RIDWatermarkScannedSegments.Load()
	d2, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(2): %v", err)
	}
	defer func() {
		if err := d2.Close(); err != nil {
			t.Fatalf("Close(2): %v", err)
		}
	}()
	scannedAfter := valuelog.RIDWatermarkScannedSegments.Load()
	if delta := scannedAfter - scannedBefore; delta != 0 {
		t.Fatalf("clean CommandWAL reopen scanned %d segments, want 0", delta)
	}

	app2, ok := d2.currentValueLogAppender().(*replayInlineAppender)
	if !ok || app2 == nil {
		t.Fatalf("expected *replayInlineAppender after reopen")
	}
	app2.mu.Lock()
	nextRIDAfterOpen := app2.nextRID
	app2.mu.Unlock()
	if nextRIDAfterOpen < nextRIDBeforeClose {
		t.Fatalf("reopened nextRID=%d < pre-close nextRID=%d", nextRIDAfterOpen, nextRIDBeforeClose)
	}
	allocated, err := app2.ReserveRIDs(1)
	if err != nil {
		t.Fatalf("ReserveRIDs: %v", err)
	}
	if allocated < nextRIDBeforeClose {
		t.Fatalf("allocated RID %d collided with pre-close nextRID %d", allocated, nextRIDBeforeClose)
	}
}

func TestCommandWALOpen_ModifiedOrRepairedSegmentInvalidatesWatermark(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	seg0 := writeRIDStartValueLogSegment(t, dir, 0, 1, 500)
	seg1 := writeRIDStartValueLogSegment(t, dir, 0, 2, 20)
	segs := []logSegment{seg0, seg1}

	saveSegmentsWatermark := func(maxRID uint64, list []logSegment) {
		t.Helper()
		vSegs := make([]valuelog.RIDWatermarkSegment, 0, len(list))
		for _, s := range list {
			info, err := os.Stat(s.path)
			if err != nil {
				t.Fatalf("Stat(%s): %v", s.path, err)
			}
			vSegs = append(vSegs, valuelog.RIDWatermarkSegment{
				Path:            s.path,
				FileID:          s.fileID,
				Lane:            uint32(s.lane),
				Size:            info.Size(),
				ModTimeUnixNano: info.ModTime().UnixNano(),
			})
		}
		if err := valuelog.SaveRIDWatermark(dir, maxRID, vSegs); err != nil {
			t.Fatalf("SaveRIDWatermark: %v", err)
		}
	}
	saveSegmentsWatermark(500, segs)

	// Clean hit: 0 segments scanned.
	nextRID, scanned, err := nextReplayAppenderRIDStartWithDirStats(dir, segs)
	if err != nil {
		t.Fatalf("clean hit: %v", err)
	}
	if scanned != 0 || nextRID != 501 {
		t.Fatalf("clean hit got (nextRID=%d, scanned=%d) want (501, 0)", nextRID, scanned)
	}

	// Simulate recovery repair appending a lower exact RID (15) into seg1.
	// Even with stale segs slice metadata, live os.Stat must detect the change
	// on seg1, skip unchanged seg0, and keep nextRID >= 501.
	w, err := valuelog.NewWriter(seg1.path, seg1.fileID)
	if err != nil {
		t.Fatalf("NewWriter(seg1): %v", err)
	}
	if _, err := w.Append(0, nil, 15, []byte("repair-low")); err != nil {
		_ = w.Close()
		t.Fatalf("Append(15): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close(seg1): %v", err)
	}

	nextRID, scanned, err = nextReplayAppenderRIDStartWithDirStats(dir, segs)
	if err != nil {
		t.Fatalf("after low repair: %v", err)
	}
	if scanned != 1 || nextRID != 501 {
		t.Fatalf("after low repair got (nextRID=%d, scanned=%d) want (501, 1)", nextRID, scanned)
	}

	// Now append a higher RID (777) into seg1. Must scan only seg1 and return 778.
	w, err = valuelog.NewWriter(seg1.path, seg1.fileID)
	if err != nil {
		t.Fatalf("NewWriter(seg1 high): %v", err)
	}
	if _, err := w.Append(0, nil, 777, []byte("repair-high")); err != nil {
		_ = w.Close()
		t.Fatalf("Append(777): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close(seg1 high): %v", err)
	}

	nextRID, scanned, err = nextReplayAppenderRIDStartWithDirStats(dir, segs)
	if err != nil {
		t.Fatalf("after high repair: %v", err)
	}
	if scanned != 1 || nextRID != 778 {
		t.Fatalf("after high repair got (nextRID=%d, scanned=%d) want (778, 1)", nextRID, scanned)
	}

	// Re-save watermark, then touch mtime only on seg0 -> must invalidate seg0.
	saveSegmentsWatermark(777, segs)
	future := time.Now().Add(3 * time.Second)
	if err := os.Chtimes(seg0.path, future, future); err != nil {
		t.Fatalf("Chtimes(seg0): %v", err)
	}
	nextRID, scanned, err = nextReplayAppenderRIDStartWithDirStats(dir, segs)
	if err != nil {
		t.Fatalf("after mtime bump: %v", err)
	}
	if scanned != 1 || nextRID != 778 {
		t.Fatalf("after mtime bump got (nextRID=%d, scanned=%d) want (778, 1)", nextRID, scanned)
	}
}

func TestCommandWALOpen_SystemLaneNeverServedFromWatermarkCache(t *testing.T) {
	// Not t.Parallel(): asserts global valuelog.RIDWatermarkScannedSegments delta.
	dir := t.TempDir()
	opts := Options{
		Dir:        dir,
		CommandWAL: true,
	}

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(1): %v", err)
	}
	ptrs, err := d.AppendValueLogValues([][]byte{bytes.Repeat([]byte("u"), 256)})
	if err != nil {
		t.Fatalf("AppendValueLogValues: %v", err)
	}
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("user-k"), ptrs[0]); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Batch.Close: %v", err)
	}

	// Create a SystemValueLogLaneID segment with an explicit high RID far above
	// the user appender's nextRID.
	const highSystemRID uint64 = 1<<40 + 77
	sysSeg := writeRIDStartValueLogSegment(t, dir, SystemValueLogLaneID, 1, highSystemRID)

	if err := d.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	wf, ok := valuelog.LoadRIDWatermark(dir)
	if !ok {
		t.Fatalf("expected vlog_rid_watermark.json after Close")
	}
	if _, cached := wf.Segments[sysSeg.fileID]; cached {
		t.Fatalf("SystemValueLogLaneID segment (fileID=%d) must not be cached", sysSeg.fileID)
	}

	// Reopen must scan ONLY the system-lane segment (not user segments) and
	// seed nextRID strictly above highSystemRID.
	scannedBefore := valuelog.RIDWatermarkScannedSegments.Load()
	d2, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(2): %v", err)
	}
	defer func() {
		if err := d2.Close(); err != nil {
			t.Fatalf("Close(2): %v", err)
		}
	}()
	if delta := valuelog.RIDWatermarkScannedSegments.Load() - scannedBefore; delta != 1 {
		t.Fatalf("reopen scanned %d segments, want 1 (only system lane)", delta)
	}
	app2, ok := d2.currentValueLogAppender().(*replayInlineAppender)
	if !ok || app2 == nil {
		t.Fatalf("expected *replayInlineAppender")
	}
	app2.mu.Lock()
	gotNextRID := app2.nextRID
	app2.mu.Unlock()
	if gotNextRID <= highSystemRID {
		t.Fatalf("reopened nextRID=%d <= highSystemRID=%d", gotNextRID, highSystemRID)
	}

	// Even if a forged watermark file includes the system-lane segment with a
	// lower max_rid, nextReplayAppenderRIDStartWithDirStats must still scan it.
	sysInfo, err := os.Stat(sysSeg.path)
	if err != nil {
		t.Fatalf("Stat(sysSeg): %v", err)
	}
	forged, err := json.Marshal(valuelog.RIDWatermarkFile{
		Version: valuelog.RIDWatermarkVersion,
		MaxRID:  10,
		Segments: map[uint32]valuelog.RIDWatermarkEntry{
			sysSeg.fileID: {
				RelPath:         valuelog.RIDWatermarkSegmentRelPath(sysSeg.path),
				Size:            sysInfo.Size(),
				ModTimeUnixNano: sysInfo.ModTime().UnixNano(),
				MaxRID:          10,
			},
		},
	})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if err := os.WriteFile(valuelog.RIDWatermarkPath(dir), forged, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	nextRID, scanned, err := nextReplayAppenderRIDStartWithDirStats(dir, []logSegment{sysSeg})
	if err != nil {
		t.Fatalf("nextReplayAppenderRIDStartWithDirStats: %v", err)
	}
	if scanned != 1 || nextRID != highSystemRID+1 {
		t.Fatalf("forged system-lane entry got (nextRID=%d, scanned=%d) want (%d, 1)", nextRID, scanned, highSystemRID+1)
	}
}

type noopExternalValueLogAppender struct{}

func (noopExternalValueLogAppender) AppendValues([][]byte) ([]page.ValuePtr, error) {
	return nil, nil
}
func (noopExternalValueLogAppender) Flush() error { return nil }
func (noopExternalValueLogAppender) Sync() error  { return nil }
func (noopExternalValueLogAppender) CurrentValueLogSegment() (string, uint32, bool) {
	return "", 0, false
}

func TestCommandWALOpen_ReplacedAppenderDoesNotOverwriteWatermarkOnClose(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	d, err := Open(Options{Dir: dir, CommandWAL: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Simulate caching.DB replacing the backend value-log appender and persisting
	// its own higher-water vlog_rid_watermark.json before backend.Close() runs.
	d.SetValueLogAppender(noopExternalValueLogAppender{})
	seg := writeRIDStartValueLogSegment(t, dir, 0, 1, 999999)
	info, err := os.Stat(seg.path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if err := valuelog.SaveRIDWatermark(dir, 999999, []valuelog.RIDWatermarkSegment{{
		Path:            seg.path,
		FileID:          seg.fileID,
		Lane:            0,
		Size:            info.Size(),
		ModTimeUnixNano: info.ModTime().UnixNano(),
	}}); err != nil {
		t.Fatalf("SaveRIDWatermark: %v", err)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	wf, ok := valuelog.LoadRIDWatermark(dir)
	if !ok {
		t.Fatalf("expected watermark file to remain valid")
	}
	if wf.MaxRID != 999999 {
		t.Fatalf("replaced replayInlineAppender overwrote watermark: got MaxRID=%d want 999999", wf.MaxRID)
	}
	entry, exists := wf.Segments[seg.fileID]
	if !exists || entry.MaxRID != 999999 {
		t.Fatalf("replaced replayInlineAppender altered segment entry: exists=%v entry=%+v", exists, entry)
	}
}

func TestNextReplayAppenderRIDStartWithDir_ParallelScanMatchesSerial(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	var segs []logSegment
	var wantMax uint64
	for i := uint32(1); i <= 20; i++ {
		lane := i % 4
		rid := uint64(i)*101 + uint64(i%3)*500
		if i == 17 {
			rid = 424242
		}
		if rid > wantMax {
			wantMax = rid
		}
		segs = append(segs, writeRIDStartValueLogSegment(t, dir, lane, i, rid))
	}
	segs = append(segs, writeRIDStartValueLogSegment(t, dir, rewriteLeafLogLaneID, 1, 123456))

	gotWithDir, scanned, err := nextReplayAppenderRIDStartWithDirStats(dir, segs)
	if err != nil {
		t.Fatalf("nextReplayAppenderRIDStartWithDirStats: %v", err)
	}
	if scanned != len(segs) {
		t.Fatalf("scanned=%d want %d", scanned, len(segs))
	}
	if gotWithDir != wantMax+1 {
		t.Fatalf("nextReplayAppenderRIDStartWithDirStats=%d want %d", gotWithDir, wantMax+1)
	}

	gotNoDir, err := nextReplayAppenderRIDStart(segs)
	if err != nil {
		t.Fatalf("nextReplayAppenderRIDStart: %v", err)
	}
	if gotNoDir != wantMax+1 {
		t.Fatalf("nextReplayAppenderRIDStart=%d want %d", gotNoDir, wantMax+1)
	}

	gotRewrite, err := nextRewriteRIDStart(segs)
	if err != nil {
		t.Fatalf("nextRewriteRIDStart: %v", err)
	}
	if gotRewrite != wantMax+1 {
		t.Fatalf("nextRewriteRIDStart=%d want %d", gotRewrite, wantMax+1)
	}
}

func TestValueLogGC_PrunesDeletedSegmentsFromRIDWatermark(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	// Create 3 unreferenced/referenced value-log segments on lane 0 so seq 1 is
	// outside the recent-segment keep window and eligible for GC deletion.
	seg1 := writeRIDStartValueLogSegment(t, dir, 0, 1, 100)
	seg2 := writeRIDStartValueLogSegment(t, dir, 0, 2, 200)
	seg3 := writeRIDStartValueLogSegment(t, dir, 0, 3, 300)
	for _, seg := range []logSegment{seg1, seg2, seg3} {
		if err := d.RegisterValueLogSegment(seg.path, seg.fileID); err != nil {
			t.Fatalf("RegisterValueLogSegment(%d): %v", seg.fileID, err)
		}
	}

	// Persist watermark containing all 3 segments.
	var vSegs []valuelog.RIDWatermarkSegment
	for _, seg := range []logSegment{seg1, seg2, seg3} {
		info, err := os.Stat(seg.path)
		if err != nil {
			t.Fatalf("Stat(%s): %v", seg.path, err)
		}
		vSegs = append(vSegs, valuelog.RIDWatermarkSegment{
			Path:            seg.path,
			FileID:          seg.fileID,
			Lane:            uint32(seg.lane),
			Size:            info.Size(),
			ModTimeUnixNano: info.ModTime().UnixNano(),
		})
	}
	if err := valuelog.SaveRIDWatermark(dir, 300, vSegs); err != nil {
		t.Fatalf("SaveRIDWatermark: %v", err)
	}

	stats, err := d.ValueLogGC(context.Background(), ValueLogGCOptions{})
	if err != nil {
		t.Fatalf("ValueLogGC: %v", err)
	}
	if stats.SegmentsDeleted == 0 {
		t.Fatalf("expected ValueLogGC to delete at least 1 unreferenced segment, got stats=%+v", stats)
	}

	wf, ok := valuelog.LoadRIDWatermark(dir)
	if !ok {
		t.Fatalf("expected vlog_rid_watermark.json to remain valid after GC")
	}
	if _, exists := wf.Segments[seg1.fileID]; exists {
		t.Fatalf("deleted segment fileID=%d still present in vlog_rid_watermark.json", seg1.fileID)
	}
	if _, exists := wf.Segments[seg3.fileID]; !exists {
		t.Fatalf("retained segment fileID=%d unexpectedly pruned from vlog_rid_watermark.json", seg3.fileID)
	}
}
