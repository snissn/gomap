package valuelog

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeTestRIDSegment(t testing.TB, dir string, lane, seq uint32, rids ...uint64) RIDWatermarkSegment {
	t.Helper()
	fileID, err := EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID(%d, %d): %v", lane, seq, err)
	}
	path := SegmentPath(dir, fileID)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", path, err)
	}
	for _, rid := range rids {
		if _, err := w.Append(0, nil, rid, []byte("payload")); err != nil {
			_ = w.Close()
			t.Fatalf("Append(rid=%d): %v", rid, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close(%s): %v", path, err)
	}
	return statTestRIDSegment(t, path, fileID, lane)
}

func statTestRIDSegment(t testing.TB, path string, fileID, lane uint32) RIDWatermarkSegment {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%s): %v", path, err)
	}
	return RIDWatermarkSegment{
		Path:            path,
		FileID:          fileID,
		Lane:            lane,
		Size:            info.Size(),
		ModTimeUnixNano: info.ModTime().UnixNano(),
	}
}

func TestRIDWatermark_SaveLoadPrune(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	vlogDir := filepath.Join(dir, "value_vlog")
	seg1 := writeTestRIDSegment(t, vlogDir, 0, 1, 10, 50)
	seg2 := writeTestRIDSegment(t, vlogDir, 1, 2, 100)
	sysSeg := writeTestRIDSegment(t, vlogDir, SystemLaneID, 1, 1<<40+9)

	// Also construct a system-lane segment with Lane=0 to verify FileID decoding
	// defense-in-depth still omits it.
	sysSegMislabelled := sysSeg
	sysSegMislabelled.Lane = 0

	if err := SaveRIDWatermark(dir, 100, []RIDWatermarkSegment{seg1, seg2, sysSeg, sysSegMislabelled}); err != nil {
		t.Fatalf("SaveRIDWatermark: %v", err)
	}
	wf, ok := LoadRIDWatermark(dir)
	if !ok {
		t.Fatalf("LoadRIDWatermark returned ok=false")
	}
	if wf.Version != RIDWatermarkVersion || wf.MaxRID != 100 {
		t.Fatalf("unexpected header: version=%d max_rid=%d", wf.Version, wf.MaxRID)
	}
	if len(wf.Segments) != 2 {
		t.Fatalf("expected 2 cached user segments, got %d", len(wf.Segments))
	}
	if _, exists := wf.Segments[sysSeg.FileID]; exists {
		t.Fatalf("system-lane segment must not be persisted in watermark")
	}
	if got := wf.Segments[seg1.FileID]; got.RelPath != "value_vlog/"+filepath.Base(seg1.Path) || got.Size != seg1.Size || got.ModTimeUnixNano != seg1.ModTimeUnixNano || got.MaxRID != 100 {
		t.Fatalf("unexpected seg1 entry: %+v", got)
	}

	// Prune seg1 and a non-existent file ID; seg2 must remain untouched.
	PruneRIDWatermarkFileIDs(dir, []uint32{seg1.FileID, 999999})
	wf2, ok := LoadRIDWatermark(dir)
	if !ok {
		t.Fatalf("LoadRIDWatermark after prune returned ok=false")
	}
	if _, exists := wf2.Segments[seg1.FileID]; exists {
		t.Fatalf("pruned seg1 still present in watermark")
	}
	if _, exists := wf2.Segments[seg2.FileID]; !exists {
		t.Fatalf("surviving seg2 missing after prune")
	}
	if wf2.MaxRID != 100 {
		t.Fatalf("prune altered MaxRID: got %d want 100", wf2.MaxRID)
	}

	// Saving with maxRID=0 must not emit zero-MaxRID segment entries.
	if err := SaveRIDWatermark(dir, 0, []RIDWatermarkSegment{seg2}); err != nil {
		t.Fatalf("SaveRIDWatermark(0): %v", err)
	}
	wf0, ok := LoadRIDWatermark(dir)
	if !ok {
		t.Fatalf("LoadRIDWatermark(0) returned ok=false")
	}
	if len(wf0.Segments) != 0 {
		t.Fatalf("expected 0 entries when maxRID=0, got %d", len(wf0.Segments))
	}
}

func TestRIDWatermark_SystemLaneNeverSatisfiedFromCache(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	vlogDir := filepath.Join(dir, "value_vlog")
	const highSystemRID uint64 = 1<<41 + 123
	sysSeg := writeTestRIDSegment(t, vlogDir, SystemLaneID, 1, highSystemRID)

	// Forge a watermark file explicitly containing the system-lane segment with
	// matching (rel_path, size, mtime_ns) and a much lower max_rid.
	forged := RIDWatermarkFile{
		Version: RIDWatermarkVersion,
		MaxRID:  10,
		Segments: map[uint32]RIDWatermarkEntry{
			sysSeg.FileID: {
				RelPath:         RIDWatermarkSegmentRelPath(sysSeg.Path),
				Size:            sysSeg.Size,
				ModTimeUnixNano: sysSeg.ModTimeUnixNano,
				MaxRID:          10,
			},
		},
	}
	data, err := json.Marshal(forged)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if err := os.WriteFile(RIDWatermarkPath(dir), data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	// Both properly labelled and Lane=0 mislabelled descriptors must miss cache.
	for _, tc := range []struct {
		name string
		seg  RIDWatermarkSegment
	}{
		{name: "labeled", seg: sysSeg},
		{name: "fileid_only", seg: RIDWatermarkSegment{Path: sysSeg.Path, FileID: sysSeg.FileID, Lane: 0, Size: sysSeg.Size, ModTimeUnixNano: sysSeg.ModTimeUnixNano}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotMax, scanned, err := MaxRIDFromSegmentsWithCacheStats(dir, []RIDWatermarkSegment{tc.seg})
			if err != nil {
				t.Fatalf("MaxRIDFromSegmentsWithCacheStats: %v", err)
			}
			if scanned != 1 {
				t.Fatalf("scanned=%d want 1", scanned)
			}
			if gotMax != highSystemRID {
				t.Fatalf("maxRID=%d want %d", gotMax, highSystemRID)
			}
		})
	}
}

func TestRIDWatermark_ParallelScanMatchesSerial(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	vlogDir := filepath.Join(dir, "value_vlog")
	leafDir := filepath.Join(dir, "leaf_vlog")

	var segs []RIDWatermarkSegment
	var wantMax uint64
	for i := uint32(1); i <= 20; i++ {
		lane := i % 4
		rid := uint64(i)*37 + uint64(i%5)*1000
		if i == 13 {
			rid = 987654
		}
		if rid > wantMax {
			wantMax = rid
		}
		segs = append(segs, writeTestRIDSegment(t, vlogDir, lane, i, rid-10, rid))
	}
	leafSeg := writeTestRIDSegment(t, leafDir, ReservedLeafLogLaneID, 1, 555555)
	segs = append(segs, leafSeg)

	// Full parallel scan (no cache).
	gotMax, scanned, err := ScanSegmentsMaxRID(segs)
	if err != nil {
		t.Fatalf("ScanSegmentsMaxRID: %v", err)
	}
	if scanned != len(segs) {
		t.Fatalf("scanned=%d want %d", scanned, len(segs))
	}
	if gotMax != wantMax {
		t.Fatalf("maxRID=%d want %d", gotMax, wantMax)
	}

	// Save watermark and verify 0-scan full hit.
	if err := SaveRIDWatermark(dir, wantMax, segs); err != nil {
		t.Fatalf("SaveRIDWatermark: %v", err)
	}
	gotMax, scanned, err = MaxRIDFromSegmentsWithCacheStats(dir, segs)
	if err != nil {
		t.Fatalf("MaxRIDFromSegmentsWithCacheStats(hit): %v", err)
	}
	if scanned != 0 || gotMax != wantMax {
		t.Fatalf("full hit got (max=%d, scanned=%d) want (%d, 0)", gotMax, scanned, wantMax)
	}

	// Invalidate 6 segments (mtime bump on 3, append higher RID on 1, add 2 new)
	// and verify parallel partial scan scans exactly those 6 segments.
	future := time.Now().Add(2 * time.Second)
	for _, idx := range []int{0, 5, 10} {
		if err := os.Chtimes(segs[idx].Path, future, future); err != nil {
			t.Fatalf("Chtimes: %v", err)
		}
		segs[idx] = statTestRIDSegment(t, segs[idx].Path, segs[idx].FileID, segs[idx].Lane)
	}
	const newHighRID uint64 = 1234567
	w, err := NewWriter(segs[2].Path, segs[2].FileID)
	if err != nil {
		t.Fatalf("NewWriter append: %v", err)
	}
	if _, err := w.Append(0, nil, newHighRID, []byte("newer")); err != nil {
		_ = w.Close()
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close append: %v", err)
	}
	segs[2] = statTestRIDSegment(t, segs[2].Path, segs[2].FileID, segs[2].Lane)
	segs = append(segs,
		writeTestRIDSegment(t, vlogDir, 0, 99, 42),
		writeTestRIDSegment(t, vlogDir, SystemLaneID, 1, 777),
	)

	gotMax, scanned, err = MaxRIDFromSegmentsWithCacheStats(dir, segs)
	if err != nil {
		t.Fatalf("MaxRIDFromSegmentsWithCacheStats(partial): %v", err)
	}
	if scanned != 6 {
		t.Fatalf("partial parallel scan scanned=%d want 6", scanned)
	}
	if gotMax != newHighRID {
		t.Fatalf("partial parallel scan maxRID=%d want %d", gotMax, newHighRID)
	}
}

func TestRIDWatermark_CorruptAndBadVersionFallback(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	vlogDir := filepath.Join(dir, "value_vlog")
	segs := []RIDWatermarkSegment{
		writeTestRIDSegment(t, vlogDir, 0, 1, 77),
		writeTestRIDSegment(t, vlogDir, 0, 2, 144),
	}

	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{name: "corrupt", payload: []byte("{bad-json")},
		{name: "bad_version", payload: []byte(`{"version":99,"max_rid":1,"segments":{}}`)},
		{name: "nil_segments", payload: []byte(`{"version":1,"max_rid":1}`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(RIDWatermarkPath(dir), tc.payload, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			gotMax, scanned, err := MaxRIDFromSegmentsWithCacheStats(dir, segs)
			if err != nil {
				t.Fatalf("MaxRIDFromSegmentsWithCacheStats: %v", err)
			}
			if scanned != 2 || gotMax != 144 {
				t.Fatalf("got (max=%d, scanned=%d) want (144, 2)", gotMax, scanned)
			}
		})
	}
}
