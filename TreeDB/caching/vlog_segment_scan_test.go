package caching

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

func TestMaxValueLogRIDFromSegmentsScansAllSegments(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	lane0Older := writeRIDValueLogSegment(t, dir, 0, 1, 200)
	lane0Tail := writeRIDValueLogSegment(t, dir, 0, 2, 22)
	lane1Tail := writeRIDValueLogSegment(t, dir, 1, 1, 33)

	segments := []logSegmentInfo{
		{path: lane0Older, size: fileSize(t, lane0Older), seq: 1, lane: 0, valueLog: true},
		{path: lane0Tail, size: fileSize(t, lane0Tail), seq: 2, lane: 0, valueLog: true},
		{path: lane1Tail, size: fileSize(t, lane1Tail), seq: 1, lane: 1, valueLog: true},
		{path: filepath.Join(dir, commitLogName(9, 9)), size: 128, seq: 9, lane: 9, valueLog: false},
	}

	maxRID, err := maxValueLogRIDFromSegments(segments)
	if err != nil {
		t.Fatalf("maxValueLogRIDFromSegments: %v", err)
	}
	if maxRID != 200 {
		t.Fatalf("maxRID=%d want 200 from older exact-RID segment", maxRID)
	}
}

func TestMaxValueLogRIDFromSegmentsScansAllLeafLogSegments(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	leafSeq1 := writeRIDValueLogSegment(t, dir, leafLogLaneID, 1, 99)
	leafSeq2 := writeRIDValueLogSegment(t, dir, leafLogLaneID, 2, 11)
	lane0Tail := writeRIDValueLogSegment(t, dir, 0, 1, 22)

	segments := []logSegmentInfo{
		{path: leafSeq1, size: fileSize(t, leafSeq1), seq: 1, lane: leafLogLaneID, valueLog: true},
		{path: leafSeq2, size: fileSize(t, leafSeq2), seq: 2, lane: leafLogLaneID, valueLog: true},
		{path: lane0Tail, size: fileSize(t, lane0Tail), seq: 1, lane: 0, valueLog: true},
	}

	maxRID, err := maxValueLogRIDFromSegments(segments)
	if err != nil {
		t.Fatalf("maxValueLogRIDFromSegments: %v", err)
	}
	if maxRID != 99 {
		t.Fatalf("maxRID=%d want 99 from older leaf-log physical writer", maxRID)
	}
}

func TestMaxValueLogRIDFromSegments_IgnoresSegmentRemovedAfterScan(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, valueLogName(0, 1))
	if err := os.WriteFile(path, []byte{0x01}, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	segments := []logSegmentInfo{
		{path: path, size: 1, seq: 1, lane: 0, valueLog: true},
	}

	if err := os.Remove(path); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	maxRID, err := maxValueLogRIDFromSegments(segments)
	if err != nil {
		t.Fatalf("maxValueLogRIDFromSegments: %v", err)
	}
	if maxRID != 0 {
		t.Fatalf("maxRID=%d want 0", maxRID)
	}
}

func writeRIDValueLogSegment(t testing.TB, dir string, lane, seq int, rid uint64) string {
	t.Helper()
	fileID, err := valuelog.EncodeFileID(uint32(lane), uint32(seq))
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	path := filepath.Join(dir, valueLogName(lane, seq))
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Append(0, nil, rid, []byte("value")); err != nil {
		_ = w.Close()
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return path
}

func fileSize(t testing.TB, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	return st.Size()
}

func appendRIDValueLogSegment(t testing.TB, path string, lane, seq int, rid uint64) {
	t.Helper()
	fileID, err := valuelog.EncodeFileID(uint32(lane), uint32(seq))
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Append(0, nil, rid, []byte("appended-value")); err != nil {
		_ = w.Close()
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func makeLogSegmentInfo(t testing.TB, path string, lane, seq int) logSegmentInfo {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%s): %v", path, err)
	}
	return logSegmentInfo{
		path:            path,
		size:            st.Size(),
		modTimeUnixNano: st.ModTime().UnixNano(),
		seq:             seq,
		lane:            lane,
		valueLog:        true,
	}
}

func writeTestWatermarkFile(t testing.TB, dir string, maxRID uint64, segments []logSegmentInfo) {
	t.Helper()
	entries := make(map[uint32]valueLogRIDWatermarkEntry, len(segments))
	for _, seg := range segments {
		fileID, err := valuelog.EncodeFileID(uint32(seg.lane), uint32(seg.seq))
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		entries[fileID] = valueLogRIDWatermarkEntry{
			RelPath:         valueLogSegmentRelPath(seg.path),
			Size:            seg.size,
			ModTimeUnixNano: seg.modTimeUnixNano,
			MaxRID:          maxRID,
		}
	}
	data, err := json.Marshal(valueLogRIDWatermarkFile{
		Version:  valueLogRIDWatermarkVersion,
		MaxRID:   maxRID,
		Segments: entries,
	})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if err := os.WriteFile(valueLogRIDWatermarkPath(dir), data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

func TestValueLogRIDWatermarkCache_CleanCloseAndReopenSkipsScan(t *testing.T) {
	// Not t.Parallel(): asserts global valueLogRIDWatermarkScannedSegments delta.
	dir := t.TempDir()
	backend := NewMockBackend()
	opts := Options{
		FlushThreshold:           1 << 20,
		ValueLogPointerThreshold: 1,
		ForceValueLogPointers:    true,
		JournalLanes:             1,
	}

	db, err := Open(dir, backend, opts)
	if err != nil {
		t.Fatalf("Open(1): %v", err)
	}
	val := bytes.Repeat([]byte("v"), 512)
	for i := 0; i < 8; i++ {
		if err := db.Set([]byte(fmt.Sprintf("k-%02d", i)), val); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if _, err := os.Stat(valueLogRIDWatermarkPath(dir)); err != nil {
		t.Fatalf("expected watermark file after Checkpoint: %v", err)
	}
	maxRIDBeforeClose := db.nextRID.Load()
	if maxRIDBeforeClose == 0 {
		t.Fatalf("expected non-zero nextRID after value-log writes")
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Verify vlog_rid_watermark.json is in dir, NOT in value_vlog/.
	if _, err := os.Stat(filepath.Join(dir, "value_vlog", valueLogRIDWatermarkFileName)); !os.IsNotExist(err) {
		t.Fatalf("watermark file must not be placed inside value_vlog/: err=%v", err)
	}

	scannedBefore := valueLogRIDWatermarkScannedSegments.Load()
	db2, err := Open(dir, backend, opts)
	if err != nil {
		t.Fatalf("Open(2): %v", err)
	}
	defer func() {
		if err := db2.Close(); err != nil {
			t.Fatalf("Close(2): %v", err)
		}
	}()
	scannedAfter := valueLogRIDWatermarkScannedSegments.Load()
	if scannedAfter != scannedBefore {
		t.Fatalf("clean reopen scanned %d segments, want 0", scannedAfter-scannedBefore)
	}
	if got := db2.nextRID.Load(); got < maxRIDBeforeClose {
		t.Fatalf("reopened nextRID=%d < pre-close nextRID=%d", got, maxRIDBeforeClose)
	}
	nextAllocated, err := db2.ReserveValueLogRIDs(1)
	if err != nil {
		t.Fatalf("ReserveValueLogRIDs: %v", err)
	}
	if nextAllocated <= maxRIDBeforeClose {
		t.Fatalf("allocated RID %d collided with pre-close maxRID %d", nextAllocated, maxRIDBeforeClose)
	}
}

func TestValueLogRIDWatermarkCache_PartialScanOnModifiedOrNewSegment(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	vlogDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	seg0 := writeRIDValueLogSegment(t, vlogDir, 0, 1, 200)
	seg1 := writeRIDValueLogSegment(t, vlogDir, 0, 2, 22)
	initialSegs := []logSegmentInfo{
		makeLogSegmentInfo(t, seg0, 0, 1),
		makeLogSegmentInfo(t, seg1, 0, 2),
	}
	writeTestWatermarkFile(t, dir, 200, initialSegs)

	// Full cache hit: 0 segments scanned.
	maxRID, scanned, err := maxValueLogRIDFromSegmentsWithCacheStats(dir, initialSegs)
	if err != nil {
		t.Fatalf("full cache hit: %v", err)
	}
	if scanned != 0 {
		t.Fatalf("full cache hit scanned=%d want 0", scanned)
	}
	if maxRID != 200 {
		t.Fatalf("full cache hit maxRID=%d want 200", maxRID)
	}

	// Modify seg1 (append RID 350) and add a new uncached seg2 (RID 310).
	// seg0 remains untouched and MUST stay a cache hit.
	appendRIDValueLogSegment(t, seg1, 0, 2, 350)
	seg2 := writeRIDValueLogSegment(t, vlogDir, 1, 1, 310)
	updatedSegs := []logSegmentInfo{
		makeLogSegmentInfo(t, seg0, 0, 1),
		makeLogSegmentInfo(t, seg1, 0, 2),
		makeLogSegmentInfo(t, seg2, 1, 1),
	}

	maxRID, scanned, err = maxValueLogRIDFromSegmentsWithCacheStats(dir, updatedSegs)
	if err != nil {
		t.Fatalf("partial scan: %v", err)
	}
	if scanned != 2 {
		t.Fatalf("partial scan scanned=%d want 2 (only modified seg1 and new seg2)", scanned)
	}
	if maxRID != 350 {
		t.Fatalf("partial scan maxRID=%d want 350", maxRID)
	}
}

func TestValueLogRIDWatermarkCache_CorruptAndMissingFallback(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	vlogDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	seg0 := writeRIDValueLogSegment(t, vlogDir, 0, 1, 77)
	seg1 := writeRIDValueLogSegment(t, vlogDir, 0, 2, 144)
	segs := []logSegmentInfo{
		makeLogSegmentInfo(t, seg0, 0, 1),
		makeLogSegmentInfo(t, seg1, 0, 2),
	}

	// Missing watermark file -> falls back to scanning all segments.
	maxRID, scanned, err := maxValueLogRIDFromSegmentsWithCacheStats(dir, segs)
	if err != nil {
		t.Fatalf("missing fallback: %v", err)
	}
	if scanned != 2 || maxRID != 144 {
		t.Fatalf("missing fallback got (maxRID=%d, scanned=%d) want (144, 2)", maxRID, scanned)
	}

	// Corrupt JSON -> falls back cleanly without error.
	if err := os.WriteFile(valueLogRIDWatermarkPath(dir), []byte("{corrupt-json"), 0o600); err != nil {
		t.Fatalf("WriteFile corrupt: %v", err)
	}
	maxRID, scanned, err = maxValueLogRIDFromSegmentsWithCacheStats(dir, segs)
	if err != nil {
		t.Fatalf("corrupt fallback: %v", err)
	}
	if scanned != 2 || maxRID != 144 {
		t.Fatalf("corrupt fallback got (maxRID=%d, scanned=%d) want (144, 2)", maxRID, scanned)
	}

	// Unsupported version -> falls back cleanly without error.
	if err := os.WriteFile(valueLogRIDWatermarkPath(dir), []byte(`{"version":999,"max_rid":1,"segments":{}}`), 0o600); err != nil {
		t.Fatalf("WriteFile bad version: %v", err)
	}
	maxRID, scanned, err = maxValueLogRIDFromSegmentsWithCacheStats(dir, segs)
	if err != nil {
		t.Fatalf("version fallback: %v", err)
	}
	if scanned != 2 || maxRID != 144 {
		t.Fatalf("version fallback got (maxRID=%d, scanned=%d) want (144, 2)", maxRID, scanned)
	}
}

func TestValueLogRIDWatermarkCache_ExactRIDRecoveryNeverCollides(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	vlogDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	// Older sealed segment holds RID 500; newer segment holds RID 20.
	older := writeRIDValueLogSegment(t, vlogDir, 0, 1, 500)
	newer := writeRIDValueLogSegment(t, vlogDir, 0, 2, 20)
	initialSegs := []logSegmentInfo{
		makeLogSegmentInfo(t, older, 0, 1),
		makeLogSegmentInfo(t, newer, 0, 2),
	}
	writeTestWatermarkFile(t, dir, 500, initialSegs)

	// Simulate exact-RID command-WAL recovery appending an older missing RID (15)
	// into the newer segment. The older segment stays cached (max_rid=500), the
	// modified newer segment is scanned (max_rid=20), and the overall max is
	// max(500, 20) = 500 so subsequent allocations never collide.
	appendRIDValueLogSegment(t, newer, 0, 2, 15)
	segsAfterOlderAppend := []logSegmentInfo{
		makeLogSegmentInfo(t, older, 0, 1),
		makeLogSegmentInfo(t, newer, 0, 2),
	}
	maxRID, scanned, err := maxValueLogRIDFromSegmentsWithCacheStats(dir, segsAfterOlderAppend)
	if err != nil {
		t.Fatalf("exact-RID older append: %v", err)
	}
	if scanned != 1 {
		t.Fatalf("exact-RID older append scanned=%d want 1", scanned)
	}
	if maxRID != 500 {
		t.Fatalf("exact-RID older append maxRID=%d want 500", maxRID)
	}

	// Now simulate exact-RID recovery appending a higher RID (600) into newer.
	appendRIDValueLogSegment(t, newer, 0, 2, 600)
	segsAfterHigherAppend := []logSegmentInfo{
		makeLogSegmentInfo(t, older, 0, 1),
		makeLogSegmentInfo(t, newer, 0, 2),
	}
	maxRID, scanned, err = maxValueLogRIDFromSegmentsWithCacheStats(dir, segsAfterHigherAppend)
	if err != nil {
		t.Fatalf("exact-RID higher append: %v", err)
	}
	if scanned != 1 {
		t.Fatalf("exact-RID higher append scanned=%d want 1", scanned)
	}
	if maxRID != 600 {
		t.Fatalf("exact-RID higher append maxRID=%d want 600", maxRID)
	}
}

func TestValueLogRIDWatermarkCache_SystemLaneNeverUnderReported(t *testing.T) {
	// Not t.Parallel(): asserts global valueLogRIDWatermarkScannedSegments delta.
	dir := t.TempDir()
	backend := NewMockBackend()
	opts := Options{
		FlushThreshold:           1 << 20,
		ValueLogPointerThreshold: 1,
		ForceValueLogPointers:    true,
		JournalLanes:             1,
	}

	db, err := Open(dir, backend, opts)
	if err != nil {
		t.Fatalf("Open(1): %v", err)
	}
	val := bytes.Repeat([]byte("v"), 512)
	for i := 0; i < 4; i++ {
		if err := db.Set([]byte(fmt.Sprintf("k-%02d", i)), val); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Simulate an AppendRawSystemValueLog write on SystemValueLogLaneID (lane 254)
	// with an explicit high RID (e.g. checksum-derived dictionary ID) far above
	// caching.DB.nextRID.
	const highSystemRID uint64 = 1<<40 + 42
	sysSegPath := writeRIDValueLogSegment(t, filepath.Join(dir, "value_vlog"), int(backenddb.SystemValueLogLaneID), 1, highSystemRID)
	sysFileID, err := valuelog.EncodeFileID(backenddb.SystemValueLogLaneID, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Watermark file must NOT cache the system-lane segment.
	wf, ok := loadValueLogRIDWatermark(dir)
	if !ok {
		t.Fatalf("expected valid watermark file after Close")
	}
	if _, cached := wf.Segments[sysFileID]; cached {
		t.Fatalf("system-lane segment (fileID=%d) must not be cached in watermark", sysFileID)
	}

	// Clean reopen must scan ONLY the system-lane segment (not user segments)
	// and observe highSystemRID.
	scannedBefore := valueLogRIDWatermarkScannedSegments.Load()
	db2, err := Open(dir, backend, opts)
	if err != nil {
		t.Fatalf("Open(2): %v", err)
	}
	defer func() {
		if err := db2.Close(); err != nil {
			t.Fatalf("Close(2): %v", err)
		}
	}()
	scannedDelta := valueLogRIDWatermarkScannedSegments.Load() - scannedBefore
	if scannedDelta != 1 {
		t.Fatalf("reopen scanned %d segments, want 1 (only system-lane segment)", scannedDelta)
	}
	if got := db2.nextRID.Load(); got < highSystemRID {
		t.Fatalf("reopened nextRID=%d < highSystemRID=%d", got, highSystemRID)
	}

	// Even if a stale/external watermark file explicitly includes the system-lane
	// segment with a lower max_rid, Open() must ignore the cached entry and scan it.
	sysSeg := makeLogSegmentInfo(t, sysSegPath, int(backenddb.SystemValueLogLaneID), 1)
	writeTestWatermarkFile(t, dir, 10, []logSegmentInfo{sysSeg})
	gotMax, scanned, err := maxValueLogRIDFromSegmentsWithCacheStats(dir, []logSegmentInfo{sysSeg})
	if err != nil {
		t.Fatalf("maxValueLogRIDFromSegmentsWithCacheStats: %v", err)
	}
	if scanned != 1 {
		t.Fatalf("explicitly cached system-lane segment scanned=%d want 1", scanned)
	}
	if gotMax != highSystemRID {
		t.Fatalf("explicitly cached system-lane segment maxRID=%d want %d", gotMax, highSystemRID)
	}
}

func TestValueLogRIDWatermarkCache_CachedWithCommandWALBackendReopenSkipsScan(t *testing.T) {
	// Not t.Parallel(): asserts global valueLogRIDWatermarkScannedSegments delta.
	dir := t.TempDir()
	backendOpts := backenddb.Options{
		Dir:        dir,
		CommandWAL: true,
	}
	cachedOpts := Options{
		FlushThreshold:           1 << 20,
		ValueLogPointerThreshold: 1,
		ForceValueLogPointers:    true,
		JournalLanes:             1,
		ExternalCommandWAL:       true,
	}

	backend1, err := backenddb.Open(backendOpts)
	if err != nil {
		t.Fatalf("backend Open(1): %v", err)
	}
	db1, err := Open(dir, backend1, cachedOpts)
	if err != nil {
		_ = backend1.Close()
		t.Fatalf("caching Open(1): %v", err)
	}
	val := bytes.Repeat([]byte("v"), 512)
	for i := 0; i < 8; i++ {
		if err := db1.Set([]byte(fmt.Sprintf("k-%02d", i)), val); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := db1.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	maxRIDBeforeClose := db1.nextRID.Load()
	if maxRIDBeforeClose == 0 {
		t.Fatalf("expected non-zero nextRID after value-log writes")
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Reopening both the CommandWAL backend (installCommandWALValueLogAppender)
	// and caching.DB must reuse vlog_rid_watermark.json and scan 0 segments.
	scannedBefore := valueLogRIDWatermarkScannedSegments.Load()
	backend2, err := backenddb.Open(backendOpts)
	if err != nil {
		t.Fatalf("backend Open(2): %v", err)
	}
	db2, err := Open(dir, backend2, cachedOpts)
	if err != nil {
		_ = backend2.Close()
		t.Fatalf("caching Open(2): %v", err)
	}
	defer func() {
		if err := db2.Close(); err != nil {
			t.Fatalf("Close(2): %v", err)
		}
	}()
	if delta := valueLogRIDWatermarkScannedSegments.Load() - scannedBefore; delta != 0 {
		t.Fatalf("clean reopen with CommandWAL backend + caching scanned %d segments, want 0", delta)
	}
	if got := db2.nextRID.Load(); got < maxRIDBeforeClose {
		t.Fatalf("reopened nextRID=%d < pre-close nextRID=%d", got, maxRIDBeforeClose)
	}
	nextAllocated, err := db2.ReserveValueLogRIDs(1)
	if err != nil {
		t.Fatalf("ReserveValueLogRIDs: %v", err)
	}
	if nextAllocated <= maxRIDBeforeClose {
		t.Fatalf("allocated RID %d collided with pre-close maxRID %d", nextAllocated, maxRIDBeforeClose)
	}
}
