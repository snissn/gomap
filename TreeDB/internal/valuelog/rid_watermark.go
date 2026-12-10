package valuelog

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/internal/atomicfile"
)

const (
	// RIDWatermarkFileName is the advisory per-segment max-RID cache file stored
	// in the DB root directory (alongside format.json and vlog_health.json).
	RIDWatermarkFileName = "vlog_rid_watermark.json"
	// RIDWatermarkVersion is the schema version of vlog_rid_watermark.json.
	RIDWatermarkVersion = 1

	// SystemLaneID is the dedicated ordinary value-log lane for system-tree
	// records (matching db.SystemValueLogLaneID). System-lane segments may carry
	// explicit or independent RIDs and are never cached or satisfied from
	// vlog_rid_watermark.json.
	SystemLaneID uint32 = ReservedLeafLogLaneID - 1

	ridWatermarkScanReaderBufferSize = 64 << 10
	ridWatermarkMaxScanWorkers       = 8
)

// RIDWatermarkScannedSegments tracks the number of value-log segments
// physically opened and scanned for max-RID discovery (used by tests to verify
// cache hits on clean reopen).
var RIDWatermarkScannedSegments atomic.Uint64

var ridWatermarkWriteMu sync.Mutex

// RIDWatermarkEntry fingerprints one non-system value-log or leaf-log segment
// in vlog_rid_watermark.json.
type RIDWatermarkEntry struct {
	RelPath         string `json:"rel_path"`
	Size            int64  `json:"size"`
	ModTimeUnixNano int64  `json:"mtime_ns"`
	MaxRID          uint64 `json:"max_rid"`
}

// RIDWatermarkFile is the on-disk JSON schema (version 1) for
// vlog_rid_watermark.json.
type RIDWatermarkFile struct {
	Version  int                          `json:"version"`
	MaxRID   uint64                       `json:"max_rid"`
	Segments map[uint32]RIDWatermarkEntry `json:"segments"`
}

// RIDWatermarkSegment describes one value-log or leaf-log segment for watermark
// lookup, scanning, or persistence.
type RIDWatermarkSegment struct {
	Path            string
	FileID          uint32
	Lane            uint32
	Size            int64
	ModTimeUnixNano int64
}

// RIDWatermarkPath returns the path to vlog_rid_watermark.json inside dir, or
// "" when dir is empty.
func RIDWatermarkPath(dir string) string {
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, RIDWatermarkFileName)
}

// RIDWatermarkSegmentRelPath returns the canonical "<parent>/<base>" relative
// path stored in vlog_rid_watermark.json.
func RIDWatermarkSegmentRelPath(path string) string {
	clean := filepath.Clean(path)
	parent := filepath.Base(filepath.Dir(clean))
	base := filepath.Base(clean)
	if parent == "." || parent == string(filepath.Separator) || parent == "" {
		return base
	}
	return parent + "/" + base
}

func isSystemLaneSegment(seg RIDWatermarkSegment) bool {
	if seg.Lane == SystemLaneID {
		return true
	}
	if seg.FileID != 0 {
		lane, _ := DecodeFileID(seg.FileID)
		if lane == SystemLaneID {
			return true
		}
	}
	return false
}

// LoadRIDWatermark loads and validates vlog_rid_watermark.json from dir.
// Missing, corrupt, or version-mismatched files return (nil, false).
func LoadRIDWatermark(dir string) (*RIDWatermarkFile, bool) {
	path := RIDWatermarkPath(dir)
	if path == "" {
		return nil, false
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) == 0 {
		return nil, false
	}
	var wf RIDWatermarkFile
	if err := json.Unmarshal(data, &wf); err != nil {
		return nil, false
	}
	if wf.Version != RIDWatermarkVersion || wf.Segments == nil {
		return nil, false
	}
	return &wf, true
}

// SaveRIDWatermark atomically persists vlog_rid_watermark.json in dir using
// the provided segments and high-water maxRID. Callers must stat segments
// before capturing maxRID so every record reflected in (size, mtime_ns) is
// guaranteed to have RID <= maxRID. System-lane segments are always omitted.
func SaveRIDWatermark(dir string, maxRID uint64, segments []RIDWatermarkSegment) error {
	path := RIDWatermarkPath(dir)
	if path == "" {
		return nil
	}
	entries := make(map[uint32]RIDWatermarkEntry, len(segments))
	if maxRID > 0 {
		for _, seg := range segments {
			if seg.FileID == 0 || seg.Path == "" || seg.Size <= 0 || seg.ModTimeUnixNano == 0 {
				continue
			}
			if isSystemLaneSegment(seg) {
				continue
			}
			entries[seg.FileID] = RIDWatermarkEntry{
				RelPath:         RIDWatermarkSegmentRelPath(seg.Path),
				Size:            seg.Size,
				ModTimeUnixNano: seg.ModTimeUnixNano,
				MaxRID:          maxRID,
			}
		}
	}
	payload := RIDWatermarkFile{
		Version:  RIDWatermarkVersion,
		MaxRID:   maxRID,
		Segments: entries,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	ridWatermarkWriteMu.Lock()
	defer ridWatermarkWriteMu.Unlock()
	return atomicfile.Write(path, data, 0o600)
}

// PruneRIDWatermarkFileIDs best-effort removes deleted segment file IDs from
// vlog_rid_watermark.json so reclaimed segments do not linger indefinitely.
func PruneRIDWatermarkFileIDs(dir string, fileIDs []uint32) {
	if dir == "" || len(fileIDs) == 0 {
		return
	}
	path := RIDWatermarkPath(dir)
	if path == "" {
		return
	}
	ridWatermarkWriteMu.Lock()
	defer ridWatermarkWriteMu.Unlock()
	wf, ok := LoadRIDWatermark(dir)
	if !ok || len(wf.Segments) == 0 {
		return
	}
	removed := false
	for _, id := range fileIDs {
		if _, exists := wf.Segments[id]; exists {
			delete(wf.Segments, id)
			removed = true
		}
	}
	if !removed {
		return
	}
	data, err := json.Marshal(wf)
	if err != nil {
		return
	}
	_ = atomicfile.Write(path, data, 0o600)
}

// MaxRIDFromSegmentsWithCacheStats returns the maximum RID across segments,
// reusing verified entries from vlog_rid_watermark.json in dir whenever
// possible and scanning all cache-miss segments in bounded parallel.
//
// A cached entry is accepted only when ALL safety invariants hold:
//   - segment is not on SystemLaneID,
//   - seg.Size > 0 and seg.ModTimeUnixNano != 0,
//   - fileID exists in cache with entry.MaxRID > 0 and exact (rel_path, size, mtime_ns) match.
func MaxRIDFromSegmentsWithCacheStats(dir string, segments []RIDWatermarkSegment) (uint64, int, error) {
	var (
		cache    *RIDWatermarkFile
		hasCache bool
	)
	if dir != "" {
		cache, hasCache = LoadRIDWatermark(dir)
	}
	var (
		maxRID uint64
		misses []RIDWatermarkSegment
	)
	for _, seg := range segments {
		if hasCache && seg.FileID != 0 && seg.Size > 0 && seg.ModTimeUnixNano != 0 && !isSystemLaneSegment(seg) {
			if entry, ok := cache.Segments[seg.FileID]; ok &&
				entry.MaxRID > 0 &&
				entry.Size == seg.Size &&
				entry.ModTimeUnixNano == seg.ModTimeUnixNano &&
				entry.RelPath == RIDWatermarkSegmentRelPath(seg.Path) {
				if entry.MaxRID > maxRID {
					maxRID = entry.MaxRID
				}
				continue
			}
		}
		misses = append(misses, seg)
	}
	scanMaxRID, scanned, err := ScanSegmentsMaxRID(misses)
	if err != nil {
		return 0, scanned, err
	}
	if scanMaxRID > maxRID {
		maxRID = scanMaxRID
	}
	return maxRID, scanned, nil
}

// ScanSegmentsMaxRID physically scans segments for their maximum RID using a
// bounded worker pool (min(runtime.GOMAXPROCS(0), 8)) when scanning multiple
// segments.
func ScanSegmentsMaxRID(segments []RIDWatermarkSegment) (uint64, int, error) {
	if len(segments) == 0 {
		return 0, 0, nil
	}
	if len(segments) == 1 {
		segMax, didScan, err := scanSegmentMaxRID(segments[0].Path, segments[0].FileID)
		if err != nil {
			return 0, 0, err
		}
		scanned := 0
		if didScan {
			scanned = 1
		}
		return segMax, scanned, nil
	}

	workers := runtime.GOMAXPROCS(0)
	if workers > ridWatermarkMaxScanWorkers {
		workers = ridWatermarkMaxScanWorkers
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(segments) {
		workers = len(segments)
	}

	var (
		nextIdx      atomic.Int64
		stop         atomic.Bool
		mu           sync.Mutex
		firstErr     error
		maxRID       uint64
		scannedCount int
	)

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			var localMax uint64
			localScanned := 0
			for {
				if stop.Load() {
					break
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(segments) {
					break
				}
				seg := segments[idx]
				segMax, didScan, err := scanSegmentMaxRID(seg.Path, seg.FileID)
				if err != nil {
					stop.Store(true)
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					break
				}
				if didScan {
					localScanned++
				}
				if segMax > localMax {
					localMax = segMax
				}
			}
			mu.Lock()
			scannedCount += localScanned
			if localMax > maxRID {
				maxRID = localMax
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return 0, scannedCount, firstErr
	}
	return maxRID, scannedCount, nil
}

func scanSegmentMaxRID(path string, fileID uint32) (uint64, bool, error) {
	reader, err := NewReaderWithBufferSize(path, fileID, ridWatermarkScanReaderBufferSize)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	RIDWatermarkScannedSegments.Add(1)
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
		return 0, false, err
	}
	if err := reader.Close(); err != nil {
		return 0, false, err
	}
	return maxRID, true, nil
}
