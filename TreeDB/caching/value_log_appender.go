package caching

import (
	"fmt"
	"os"
	"sync"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

type cachingValueLogAppender struct {
	db   *DB
	lane *lane
}

var _ backenddb.ValueLogAppender = (*cachingValueLogAppender)(nil)
var _ backenddb.ValueLogAppenderCurrentSegmentProvider = (*cachingValueLogAppender)(nil)
var _ backenddb.ValueLogExternalRefFlusher = (*cachingValueLogAppender)(nil)
var _ backenddb.ValueLogRecordReader = (*cachingValueLogAppender)(nil)

func newCachingValueLogAppender(db *DB, l *lane) backenddb.ValueLogAppender {
	return &cachingValueLogAppender{db: db, lane: l}
}

func (a *cachingValueLogAppender) AppendValues(values [][]byte) ([]page.ValuePtr, error) {
	if a == nil || a.db == nil || a.lane == nil {
		return nil, errWALUnavailable
	}
	if len(values) == 0 {
		return nil, nil
	}
	if err := durabilitycut.EmitBasic(durabilitycut.BeforeDependencyAppend, durabilitycut.ResourceValueLog, a.db.dir); err != nil {
		return nil, err
	}
	startRID, err := a.db.ReserveValueLogRIDs(len(values))
	if err != nil {
		return nil, err
	}
	records := getValueLogRecords(len(values))
	defer putValueLogRecordsNoClear(records)
	for i := range values {
		records[i] = valuelog.Record{
			RID:   startRID + uint64(i),
			Value: values[i],
		}
	}
	ptrs, err := a.appendRecords(records)
	if err != nil {
		return nil, err
	}
	if err := a.emitDependencyAppend(ptrs); err != nil {
		putValueLogPtrs(ptrs)
		return nil, err
	}
	if len(ptrs) != len(values) {
		putValueLogPtrs(ptrs)
		return nil, fmt.Errorf("cachingdb: value-log appender returned %d ptrs for %d values", len(ptrs), len(values))
	}
	return ptrs, nil
}

func (a *cachingValueLogAppender) appendRecords(records []valuelog.Record) ([]page.ValuePtr, error) {
	nativeLanes := a.db.nativeRootValueLogAppendLanesSnapshot()
	laneCount := len(nativeLanes)
	usesHotLaneMap := false
	if laneCount == 0 {
		if a.db.valueLogGenerationPolicy == uint8(backenddb.ValueLogGenerationHotWarmCold) && len(a.db.valueLogHotLanes) > 0 {
			laneCount = len(a.db.valueLogHotLanes)
			usesHotLaneMap = true
		} else {
			laneCount = len(a.db.lanes)
		}
	}
	resolveLane := func(laneIdx int) *lane {
		if len(nativeLanes) > 0 {
			return nativeLanes[laneIdx]
		}
		return &a.db.lanes[laneIdx]
	}
	resolveLaneIdx := func(rid uint64) int {
		if len(nativeLanes) > 0 {
			return int((rid - 1) % uint64(len(nativeLanes)))
		}
		if usesHotLaneMap {
			return a.db.valueLogHotLanes[(rid-1)%uint64(len(a.db.valueLogHotLanes))]
		}
		return int((rid - 1) % uint64(len(a.db.lanes)))
	}
	if laneCount <= 1 || len(records) == 1 {
		l := a.lane
		if laneCount > 1 {
			l = resolveLane(resolveLaneIdx(records[0].RID))
		}
		ptrs, err := a.appendRecordsToLane(l, records)
		if err != nil {
			return nil, err
		}
		out := append([]page.ValuePtr(nil), ptrs...)
		putValueLogPtrs(ptrs)
		return out, nil
	}

	// Stride records across value-log lanes by RID modulo laneCount rather than
	// contiguous key-range chunks. Spreading adjacent sorted keys across all
	// lanes prevents concurrent readers from thundering-herding onto a single
	// grouped Zstd frame and thrashing groupedFrameCache evictions.
	//
	// Fast path: when RIDs are sequential (always true for AppendValues), lane
	// assignment is strictly periodic, avoiding per-lane index slice allocations.
	sequentialRIDs := true
	baseRID := records[0].RID
	for i := 1; i < len(records); i++ {
		if records[i].RID != baseRID+uint64(i) {
			sequentialRIDs = false
			break
		}
	}
	if sequentialRIDs && !usesHotLaneMap {
		chunks := laneCount
		if len(records) < chunks {
			chunks = len(records)
		}
		type strideBatch struct {
			offset  int
			laneIdx int
			records []valuelog.Record
			ptrs    []page.ValuePtr
			err     error
		}
		var batchesInline [16]strideBatch
		batches := batchesInline[:0]
		if chunks <= len(batchesInline) {
			batches = batchesInline[:chunks]
		} else {
			batches = make([]strideBatch, chunks)
		}
		startLane := resolveLaneIdx(baseRID)
		n := len(records)
		for c := 0; c < chunks; c++ {
			cnt := (n - c + chunks - 1) / chunks
			recBuf := getValueLogRecordsCap(cnt)
			for idx := c; idx < n; idx += chunks {
				recBuf = append(recBuf, records[idx])
			}
			batches[c] = strideBatch{
				offset:  c,
				laneIdx: (startLane + c) % laneCount,
				records: recBuf,
			}
		}
		defer func() {
			for i := range batches {
				putValueLogRecordsNoClear(batches[i].records)
				putValueLogPtrs(batches[i].ptrs)
			}
		}()
		var wg sync.WaitGroup
		for i := range batches {
			b := &batches[i]
			l := resolveLane(b.laneIdx)
			wg.Add(1)
			go func(b *strideBatch, l *lane) {
				defer wg.Done()
				b.ptrs, b.err = a.appendRecordsToLane(l, b.records)
			}(b, l)
		}
		wg.Wait()
		out := make([]page.ValuePtr, n)
		for i := range batches {
			b := &batches[i]
			if b.err != nil {
				return nil, b.err
			}
			if len(b.ptrs) != len(b.records) {
				return nil, fmt.Errorf("cachingdb: value-log append writer %d returned %d ptrs for %d records", b.laneIdx, len(b.ptrs), len(b.records))
			}
			pos := b.offset
			for _, ptr := range b.ptrs {
				out[pos] = ptr
				pos += chunks
			}
		}
		return out, nil
	}

	type laneBatch struct {
		laneIdx int
		indexes []int
		records []valuelog.Record
		ptrs    []page.ValuePtr
		err     error
	}
	byLane := make(map[int]*laneBatch, laneCount)
	active := make([]*laneBatch, 0, laneCount)
	for i := range records {
		laneIndex := resolveLaneIdx(records[i].RID)
		b := byLane[laneIndex]
		if b == nil {
			b = &laneBatch{laneIdx: laneIndex}
			byLane[laneIndex] = b
			active = append(active, b)
		}
		b.indexes = append(b.indexes, i)
	}
	for _, b := range active {
		b.records = getValueLogRecordsCap(len(b.indexes))
		for _, idx := range b.indexes {
			b.records = append(b.records, records[idx])
		}
	}
	defer func() {
		for _, b := range active {
			putValueLogRecordsNoClear(b.records)
			putValueLogPtrs(b.ptrs)
		}
	}()
	var wg sync.WaitGroup
	for _, b := range active {
		l := resolveLane(b.laneIdx)
		wg.Add(1)
		go func(b *laneBatch, l *lane) {
			defer wg.Done()
			b.ptrs, b.err = a.appendRecordsToLane(l, b.records)
		}(b, l)
	}
	wg.Wait()
	out := make([]page.ValuePtr, len(records))
	for _, b := range active {
		if b.err != nil {
			return nil, b.err
		}
		if len(b.ptrs) != len(b.indexes) {
			return nil, fmt.Errorf("cachingdb: value-log append writer %d returned %d ptrs for %d records", b.laneIdx, len(b.ptrs), len(b.indexes))
		}
		for i, idx := range b.indexes {
			out[idx] = b.ptrs[i]
		}
	}
	return out, nil
}

func (a *cachingValueLogAppender) appendRecordsToLane(l *lane, records []valuelog.Record) ([]page.ValuePtr, error) {
	if l == nil {
		return nil, errWALUnavailable
	}
	var bytes int
	for i := range records {
		bytes += len(records[i].Value)
	}
	start := time.Now()
	l.nativeRootAppendCalls.Add(1)
	l.nativeRootAppendRecords.Add(uint64(len(records)))
	l.nativeRootAppendBytes.Add(uint64(bytes))
	var (
		ptrs []page.ValuePtr
		err  error
	)
	autoFlushDeferred := durabilitycut.Enabled()
	if a.db.nativeBuildUseStagedDict.Load() && a.db.dictCurrentCached.Load() == 0 {
		if stagedID, stagedBytes := a.db.loadStagedBootstrapDict(); stagedID != 0 && len(stagedBytes) > 0 {
			ptrs, err = a.db.appendValueLogObservedWithAutoFlush(l, stagedID, stagedBytes, records, journalDurabilityNone, nil, autoFlushDeferred)
		} else {
			ptrs, err = a.db.appendValueLogForRecordsBuffered(l, records, journalDurabilityNone, autoFlushDeferred)
		}
	} else {
		ptrs, err = a.db.appendValueLogForRecordsBuffered(l, records, journalDurabilityNone, autoFlushDeferred)
	}
	l.nativeRootAppendWallNs.Add(uint64(time.Since(start).Nanoseconds()))
	if err != nil {
		l.nativeRootAppendErrors.Add(1)
	}
	return ptrs, err
}

func (a *cachingValueLogAppender) appendLaneCount() int {
	if lanes := a.db.nativeRootValueLogAppendLanesSnapshot(); len(lanes) > 0 {
		return len(lanes)
	}
	if a.db.valueLogGenerationPolicy == uint8(backenddb.ValueLogGenerationHotWarmCold) && len(a.db.valueLogHotLanes) > 0 {
		return len(a.db.valueLogHotLanes)
	}
	return len(a.db.lanes)
}

func (a *cachingValueLogAppender) appendLaneIndexForRID(rid uint64) int {
	if lanes := a.db.nativeRootValueLogAppendLanesSnapshot(); len(lanes) > 0 {
		return int((rid - 1) % uint64(len(lanes)))
	}
	return a.laneForRID(rid)
}

func (a *cachingValueLogAppender) appendLane(index int) *lane {
	if lanes := a.db.nativeRootValueLogAppendLanesSnapshot(); len(lanes) > 0 {
		return lanes[index]
	}
	return &a.db.lanes[index]
}

func (a *cachingValueLogAppender) laneForRID(rid uint64) int {
	if a.db.valueLogGenerationPolicy == uint8(backenddb.ValueLogGenerationHotWarmCold) && len(a.db.valueLogHotLanes) > 0 {
		return a.db.valueLogHotLanes[(rid-1)%uint64(len(a.db.valueLogHotLanes))]
	}
	return int((rid - 1) % uint64(len(a.db.lanes)))
}

func (a *cachingValueLogAppender) ReadValueLogRecordAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	if a == nil || a.db == nil {
		return nil, errWALUnavailable
	}
	return a.db.readValueLogAppend(nil, ptr, dst)
}

func (a *cachingValueLogAppender) emitDependencyAppend(ptrs []page.ValuePtr) error {
	if !durabilitycut.Enabled() {
		return nil
	}
	paths := make([]string, 0, len(ptrs))
	seen := make(map[string]struct{}, len(ptrs))
	for _, ptr := range ptrs {
		path := valuelog.SegmentPath(a.db.valueLogDir, ptr.FileID)
		if lane := a.db.valueLogLaneForFileID(ptr.FileID); lane != nil {
			if dir := a.db.valueLogDirForLane(lane); dir != "" {
				path = valuelog.SegmentPath(dir, ptr.FileID)
			}
		}
		if _, ok := seen[path]; ok {
			continue
		}
		seen[path] = struct{}{}
		paths = append(paths, path)
	}
	return durabilitycut.Emit(durabilitycut.Event{Point: durabilitycut.AfterDependencyAppend, Resource: durabilitycut.ResourceValueLog, Root: a.db.dir, Paths: paths})
}

func (a *cachingValueLogAppender) ReserveRIDs(count int) (uint64, error) {
	if a == nil || a.db == nil || a.lane == nil {
		return 0, errWALUnavailable
	}
	return a.db.ReserveValueLogRIDs(count)
}

func (a *cachingValueLogAppender) Flush() error {
	if a == nil || a.db == nil || a.lane == nil {
		return errWALUnavailable
	}
	return a.db.flushPendingValueLogLanes(false, valueLogSyncPathPendingBarrier)
}

func (a *cachingValueLogAppender) Sync() error {
	if a == nil || a.db == nil || a.lane == nil {
		return errWALUnavailable
	}
	return a.db.flushPendingValueLogLanes(true, valueLogSyncPathPendingBarrier)
}

func (a *cachingValueLogAppender) FlushValueLogExternalRefs(fileIDs []uint32, sync bool) error {
	if a == nil || a.db == nil || a.lane == nil {
		return errWALUnavailable
	}
	if len(fileIDs) == 0 {
		return a.db.flushPendingValueLogLanes(sync, valueLogSyncPathPendingBarrier)
	}
	seenLanes := make(map[*lane]struct{}, len(fileIDs))
	activeFileIDs := make(map[uint32]struct{}, len(fileIDs))
	for _, fileID := range fileIDs {
		if fileID == 0 || !page.IsValueLogFileID(fileID) {
			continue
		}
		l := a.db.valueLogLaneForFileID(fileID)
		if l == nil {
			continue
		}
		if _, ok := seenLanes[l]; !ok {
			seenLanes[l] = struct{}{}
			activeFileID, err := a.db.flushValueLogLaneForExternalRefFileIDs(l, fileIDs, sync)
			if err != nil {
				return err
			}
			if activeFileID != 0 {
				activeFileIDs[activeFileID] = struct{}{}
			}
		}
	}
	if !sync {
		return nil
	}
	seenFiles := make(map[uint32]struct{}, len(fileIDs))
	for _, fileID := range fileIDs {
		if fileID == 0 || !page.IsValueLogFileID(fileID) {
			continue
		}
		if _, ok := activeFileIDs[fileID]; ok {
			continue
		}
		if _, ok := seenFiles[fileID]; ok {
			continue
		}
		seenFiles[fileID] = struct{}{}
		if err := a.syncValueLogExternalRefSegment(fileID); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) flushValueLogLaneForExternalRefFileIDs(l *lane, fileIDs []uint32, sync bool) (uint32, error) {
	if db == nil || l == nil {
		return 0, errWALUnavailable
	}
	waitStart := time.Now()
	l.vlogMu.Lock()
	waited := time.Since(waitStart)
	defer l.vlogMu.Unlock()

	var activeFileID uint32
	if l.vlogPath != "" && l.vlogSeq > 0 {
		if fileID, err := valuelog.EncodeFileID(uint32(l.id), uint32(l.vlogSeq)); err == nil {
			activeFileID = fileID
		}
	}
	w := l.vlog
	if w == nil {
		// A path/sequence without an active writer is not an active durability
		// owner. Return no active ID so the caller directly syncs the segment.
		return 0, nil
	}
	if l.vlogDirty.Load() || valueWriterPendingBytes(w) > 0 {
		start := time.Now()
		err := w.Flush()
		if db.testOnVlogFlush != nil {
			db.testOnVlogFlush(int(l.id))
		}
		db.debugVlogTiming("vlog_flush", int(l.id), "vlogMu", waited, time.Since(start))
		if err != nil {
			return activeFileID, err
		}
		l.vlogDirty.Store(false)
		if db.relaxedSync {
			l.vlogSyncPending.Store(false)
		}
		l.backendReadFlushedSeq.Store(l.backendReadDirtySeq.Load())
	}
	if !sync || db.relaxedSync {
		return activeFileID, nil
	}
	if l.vlogDirSyncPending {
		dir := db.valueLogDirForLane(l)
		resource := durabilitycut.ResourceValueLog
		if db.isLeafLogAppendLane(l) {
			resource = durabilitycut.ResourceOuterLeaf
		}
		if err := db.syncValueLogDirStrict(dir, resource); err != nil {
			return activeFileID, err
		}
		l.vlogDirSyncPending = false
		if len(l.vlogUnsyncedRotatedPaths) == 0 {
			l.vlogDeferredRotationSyncPending.Store(false)
		}
	}
	if db.valueLogMaterializationSyncCoversFileIDMuHeld(l, w, activeFileID, fileIDs) {
		return activeFileID, nil
	}
	start := time.Now()
	err := w.Sync()
	elapsed := time.Since(start)
	db.observeValueLogSync(valueLogSyncPathExternalRef, waited, elapsed, err)
	if db.testOnVlogSync != nil {
		db.testOnVlogSync(int(l.id))
	}
	db.debugVlogTiming("vlog_sync", int(l.id), "vlogMu", waited, elapsed)
	if err == nil {
		l.vlogDirty.Store(false)
		l.vlogSyncPending.Store(false)
		l.backendReadFlushedSeq.Store(l.backendReadDirtySeq.Load())
	}
	return activeFileID, err
}

func valueWriterPendingBytes(w valueWriter) int {
	if pending, ok := w.(interface{ PendingBytes() int }); ok {
		return pending.PendingBytes()
	}
	return 0
}

func (db *DB) valueLogMaterializationSyncCoversFileIDMuHeld(l *lane, w valueWriter, activeFileID uint32, fileIDs []uint32) bool {
	// Durable batch writes retain l.syncing from value materialization through
	// command-WAL external-reference ordering. A successful materialization
	// sync therefore covers the whole append-only active file at the recorded
	// boundary. Reuse is safe only while the writer identity (file/sequence) and
	// size remain unchanged; every uncertainty falls back to another sync.
	if db == nil || l == nil || w == nil || activeFileID == 0 || !l.syncing.Load() ||
		!l.vlogMaterializationSyncValid || l.vlogMaterializationSyncFileID != activeFileID ||
		l.vlogMaterializationSyncSeq != l.vlogSeq || l.vlogMaterializationSyncSize < 0 ||
		w.Size() != l.vlogMaterializationSyncSize {
		return false
	}
	for _, fileID := range fileIDs {
		if fileID == activeFileID {
			return true
		}
	}
	return false
}

func (a *cachingValueLogAppender) syncValueLogExternalRefSegment(fileID uint32) (retErr error) {
	if a == nil || a.db == nil || fileID == 0 {
		return errWALUnavailable
	}
	start := time.Now()
	defer func() {
		a.db.observeValueLogSync(valueLogSyncPathExternalRef, 0, time.Since(start), retErr)
	}()
	path := valuelog.SegmentPath(a.db.valueLogDir, fileID)
	if l := a.db.valueLogLaneForFileID(fileID); l != nil {
		dir := a.db.valueLogDirForLane(l)
		if dir != "" {
			path = valuelog.SegmentPath(dir, fileID)
		}
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if err := a.db.syncRotatedValueLogFile(f); err != nil {
		return err
	}
	if l := a.db.valueLogLaneForFileID(fileID); l != nil {
		l.vlogMu.Lock()
		delete(l.vlogUnsyncedRotatedPaths, fileID)
		if len(l.vlogUnsyncedRotatedPaths) == 0 && !l.vlogDirSyncPending {
			l.vlogDeferredRotationSyncPending.Store(false)
		}
		l.vlogMu.Unlock()
	}
	return nil
}

func (db *DB) syncRotatedValueLogFile(f *os.File) error {
	if db == nil || f == nil {
		return errWALUnavailable
	}
	// Rotated segments no longer have an active writer whose DurabilityStats can
	// own this direct file-sync observation. Keep this telemetry DB-owned so the
	// aggregate can add it to active-writer stats exactly once.
	start := time.Now()
	var err error
	if db.testSyncRotatedValueLogFile != nil {
		err = db.testSyncRotatedValueLogFile(f)
	} else {
		err = f.Sync()
	}
	db.valueLogRotatedFileSyncCalls.Add(1)
	if ns := time.Since(start).Nanoseconds(); ns > 0 {
		db.valueLogRotatedFileSyncNs.Add(uint64(ns))
	}
	if err != nil {
		db.valueLogRotatedFileSyncErrors.Add(1)
	}
	return err
}

func cachingValueLogSegmentForLane(l *lane) (string, uint32, bool) {
	if l == nil {
		return "", 0, false
	}
	l.vlogMu.Lock()
	path := l.vlogPath
	seq := l.vlogSeq
	l.vlogMu.Unlock()
	if path == "" || seq <= 0 {
		return "", 0, false
	}
	fileID, err := valuelog.EncodeFileID(uint32(l.id), uint32(seq))
	if err != nil {
		return "", 0, false
	}
	return path, fileID, true
}

func (a *cachingValueLogAppender) CurrentValueLogSegment() (string, uint32, bool) {
	if a == nil || a.db == nil || a.lane == nil {
		return "", 0, false
	}
	return cachingValueLogSegmentForLane(a.lane)
}

func (a *cachingValueLogAppender) CurrentValueLogSegmentsSnapshot() ([]backenddb.ValueLogAppenderSegment, error) {
	if a == nil || a.db == nil || a.lane == nil {
		return nil, errWALUnavailable
	}
	if len(a.db.lanes) == 0 {
		path, fileID, ok := cachingValueLogSegmentForLane(a.lane)
		if !ok {
			return nil, nil
		}
		return []backenddb.ValueLogAppenderSegment{{Path: path, FileID: fileID}}, nil
	}
	lanes := a.db.allValueLogWriterLanesSnapshot()
	segments := make([]backenddb.ValueLogAppenderSegment, 0, len(lanes))
	for _, l := range lanes {
		l.vlogMu.Lock()
		path, seq := l.vlogPath, l.vlogSeq
		l.vlogMu.Unlock()
		if path == "" || seq <= 0 {
			continue
		}
		fileID, err := valuelog.EncodeFileID(uint32(l.id), uint32(seq))
		if err != nil {
			return nil, fmt.Errorf("cachingdb: encode current value-log lane %d segment: %w", l.id, err)
		}
		segments = append(segments, backenddb.ValueLogAppenderSegment{Path: path, FileID: fileID})
	}
	return segments, nil
}
