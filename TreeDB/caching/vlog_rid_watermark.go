package caching

import (
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

const (
	valueLogRIDWatermarkFileName = valuelog.RIDWatermarkFileName
	valueLogRIDWatermarkVersion  = valuelog.RIDWatermarkVersion
)

// valueLogRIDWatermarkScannedSegments tracks the number of value-log segments
// physically opened and scanned for max RID discovery (used by tests to verify
// cache hits on clean reopen).
var valueLogRIDWatermarkScannedSegments = &valuelog.RIDWatermarkScannedSegments

type valueLogRIDWatermarkEntry = valuelog.RIDWatermarkEntry

type valueLogRIDWatermarkFile = valuelog.RIDWatermarkFile

func valueLogRIDWatermarkPath(dir string) string {
	return valuelog.RIDWatermarkPath(dir)
}

func valueLogSegmentRelPath(path string) string {
	return valuelog.RIDWatermarkSegmentRelPath(path)
}

func loadValueLogRIDWatermark(dir string) (*valueLogRIDWatermarkFile, bool) {
	return valuelog.LoadRIDWatermark(dir)
}

func maxValueLogRIDFromSegmentsWithCache(dir string, segments []logSegmentInfo) (uint64, error) {
	maxRID, _, err := maxValueLogRIDFromSegmentsWithCacheStats(dir, segments)
	return maxRID, err
}

func maxValueLogRIDFromSegmentsWithCacheStats(dir string, segments []logSegmentInfo) (uint64, int, error) {
	vSegs := make([]valuelog.RIDWatermarkSegment, 0, len(segments))
	for _, seg := range segments {
		if !seg.valueLog || seg.size <= 0 || seg.lane < 0 || seg.seq < 0 {
			continue
		}
		fileID, err := valuelog.EncodeFileID(uint32(seg.lane), uint32(seg.seq))
		if err != nil {
			return 0, 0, err
		}
		vSegs = append(vSegs, valuelog.RIDWatermarkSegment{
			Path:            seg.path,
			FileID:          fileID,
			Lane:            uint32(seg.lane),
			Size:            seg.size,
			ModTimeUnixNano: seg.modTimeUnixNano,
		})
	}
	return valuelog.MaxRIDFromSegmentsWithCacheStats(dir, vSegs)
}

// persistValueLogRIDWatermark atomically writes vlog_rid_watermark.json in
// db.rootDir with the current (size, mtime_ns, max_rid) fingerprint of all
// non-empty value-log and leaf-log segments. It is best-effort because the
// watermark is purely an advisory cache; if missing, stale, or corrupt, Open()
// transparently falls back to scanning any uncached or modified segments.
func (db *DB) persistValueLogRIDWatermark() {
	if db == nil || db.rootDir == "" {
		return
	}
	// Stat all value-log/leaf-log segments FIRST, then load db.nextRID AFTER
	// statting. Every record whose bytes are reflected in a segment's size and
	// mtime reserved its RID from db.nextRID before the write, so maxRID loaded
	// after statting is guaranteed >= the true max RID in every statted segment.
	segments, _ := listNonEmptySplitLogSegments("", db.valueLogDir, db.leafLogDir)
	maxRID := db.nextRID.Load()
	vSegs := make([]valuelog.RIDWatermarkSegment, 0, len(segments))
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
		vSegs = append(vSegs, valuelog.RIDWatermarkSegment{
			Path:            seg.path,
			FileID:          fileID,
			Lane:            uint32(seg.lane),
			Size:            seg.size,
			ModTimeUnixNano: seg.modTimeUnixNano,
		})
	}
	_ = valuelog.SaveRIDWatermark(db.rootDir, maxRID, vSegs)
}
