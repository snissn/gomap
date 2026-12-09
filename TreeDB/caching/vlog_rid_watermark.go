package caching

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/atomicfile"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

const (
	valueLogRIDWatermarkFileName = "vlog_rid_watermark.json"
	valueLogRIDWatermarkVersion  = 1
)

// valueLogRIDWatermarkScannedSegments tracks the number of value-log segments
// physically opened and scanned for max RID discovery (used by tests to verify
// cache hits on clean reopen).
var valueLogRIDWatermarkScannedSegments atomic.Uint64

type valueLogRIDWatermarkEntry struct {
	RelPath         string `json:"rel_path"`
	Size            int64  `json:"size"`
	ModTimeUnixNano int64  `json:"mtime_ns"`
	MaxRID          uint64 `json:"max_rid"`
}

type valueLogRIDWatermarkFile struct {
	Version  int                                  `json:"version"`
	MaxRID   uint64                               `json:"max_rid"`
	Segments map[uint32]valueLogRIDWatermarkEntry `json:"segments"`
}

func valueLogRIDWatermarkPath(dir string) string {
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, valueLogRIDWatermarkFileName)
}

func valueLogSegmentRelPath(path string) string {
	clean := filepath.Clean(path)
	parent := filepath.Base(filepath.Dir(clean))
	base := filepath.Base(clean)
	if parent == "." || parent == string(filepath.Separator) || parent == "" {
		return base
	}
	return parent + "/" + base
}

func loadValueLogRIDWatermark(dir string) (*valueLogRIDWatermarkFile, bool) {
	path := valueLogRIDWatermarkPath(dir)
	if path == "" {
		return nil, false
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) == 0 {
		return nil, false
	}
	var wf valueLogRIDWatermarkFile
	if err := json.Unmarshal(data, &wf); err != nil {
		return nil, false
	}
	if wf.Version != valueLogRIDWatermarkVersion || wf.Segments == nil {
		return nil, false
	}
	return &wf, true
}

func maxValueLogRIDFromSegmentsWithCache(dir string, segments []logSegmentInfo) (uint64, error) {
	maxRID, _, err := maxValueLogRIDFromSegmentsWithCacheStats(dir, segments)
	return maxRID, err
}

func maxValueLogRIDFromSegmentsWithCacheStats(dir string, segments []logSegmentInfo) (uint64, int, error) {
	cache, hasCache := loadValueLogRIDWatermark(dir)
	var maxRID uint64
	scanned := 0
	for _, seg := range segments {
		if !seg.valueLog || seg.size <= 0 || seg.lane < 0 || seg.seq < 0 {
			continue
		}
		fileID, err := valuelog.EncodeFileID(uint32(seg.lane), uint32(seg.seq))
		if err != nil {
			return 0, scanned, err
		}
		// System value-log segments (SystemValueLogLaneID) can carry explicit
		// or system-allocator RIDs independent of caching.DB.nextRID, so never
		// satisfy them from the watermark cache.
		if hasCache && seg.modTimeUnixNano != 0 && seg.lane != int(backenddb.SystemValueLogLaneID) {
			if entry, ok := cache.Segments[fileID]; ok &&
				entry.MaxRID > 0 &&
				entry.Size == seg.size &&
				entry.ModTimeUnixNano == seg.modTimeUnixNano &&
				entry.RelPath == valueLogSegmentRelPath(seg.path) {
				if entry.MaxRID > maxRID {
					maxRID = entry.MaxRID
				}
				continue
			}
		}
		segMaxRID, err := scanValueLogSegmentMaxRID(seg.path, fileID)
		if err != nil {
			return 0, scanned, err
		}
		scanned++
		if segMaxRID > maxRID {
			maxRID = segMaxRID
		}
	}
	return maxRID, scanned, nil
}

func scanValueLogSegmentMaxRID(path string, fileID uint32) (uint64, error) {
	reader, err := valuelog.NewReader(path, fileID)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	valueLogRIDWatermarkScannedSegments.Add(1)
	reader.DisableValueDecode()
	var maxRID uint64
	for {
		rid, _, err := reader.ReadNextMeta()
		if err == nil {
			if rid > maxRID {
				maxRID = rid
			}
			continue
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		_ = reader.Close()
		return 0, err
	}
	if err := reader.Close(); err != nil {
		return 0, err
	}
	return maxRID, nil
}

// persistValueLogRIDWatermark atomically writes vlog_rid_watermark.json in
// db.dir with the current (size, mtime_ns, max_rid) fingerprint of all
// non-empty value-log and leaf-log segments. It is best-effort because the
// watermark is purely an advisory cache; if missing, stale, or corrupt, Open()
// transparently falls back to scanning any uncached or modified segments.
func (db *DB) persistValueLogRIDWatermark() {
	if db == nil || db.rootDir == "" {
		return
	}
	path := valueLogRIDWatermarkPath(db.rootDir)
	if path == "" {
		return
	}
	// Stat all value-log/leaf-log segments FIRST, then load db.nextRID AFTER
	// statting. Every record whose bytes are reflected in a segment's size and
	// mtime reserved its RID from db.nextRID before the write, so maxRID loaded
	// after statting is guaranteed >= the true max RID in every statted segment.
	segments, _ := listNonEmptySplitLogSegments("", db.valueLogDir, db.leafLogDir)
	maxRID := db.nextRID.Load()
	entries := make(map[uint32]valueLogRIDWatermarkEntry, len(segments))
	for _, seg := range segments {
		if !seg.valueLog || seg.size <= 0 || seg.lane < 0 || seg.seq < 0 || seg.modTimeUnixNano == 0 {
			continue
		}
		// Skip system value-log segments: AppendRawSystemValueLog accepts
		// explicit RIDs (e.g., dictionary IDs) or uses systemVLogNextRID
		// independently of caching.DB.nextRID. Leaving them uncached forces
		// Open() to scan these small metadata segments for their exact max RID.
		if seg.lane == int(backenddb.SystemValueLogLaneID) {
			continue
		}
		fileID, err := valuelog.EncodeFileID(uint32(seg.lane), uint32(seg.seq))
		if err != nil {
			continue
		}
		entries[fileID] = valueLogRIDWatermarkEntry{
			RelPath:         valueLogSegmentRelPath(seg.path),
			Size:            seg.size,
			ModTimeUnixNano: seg.modTimeUnixNano,
			MaxRID:          maxRID,
		}
	}
	payload := valueLogRIDWatermarkFile{
		Version:  valueLogRIDWatermarkVersion,
		MaxRID:   maxRID,
		Segments: entries,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	_ = atomicfile.Write(path, data, 0o600)
}
