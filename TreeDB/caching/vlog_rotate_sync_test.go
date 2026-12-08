package caching

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

func TestRotateValueLogDefersSyncUnderExternalCommandWAL(t *testing.T) {
	dir := t.TempDir()
	backend := NewMockBackend()
	db, err := Open(dir, backend, Options{
		ExternalCommandWAL:       true,
		RelaxedSync:              false,
		FlushThreshold:           1 << 20,
		ValueLogPointerThreshold: 1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if len(db.lanes) == 0 {
		t.Fatalf("expected at least one lane")
	}
	l := &db.lanes[0]

	// Append one record so the initial segment is created and non-empty.
	l.vlogMu.Lock()
	if err := db.ensureValueLogWriterMuHeld(l); err != nil {
		l.vlogMu.Unlock()
		t.Fatalf("ensureValueLogWriterMuHeld: %v", err)
	}
	initialPath := l.vlogPath
	initialSeq := l.vlogSeq
	w := l.vlog
	if _, err := w.Append(0, nil, 1, []byte("payload-before-rotate")); err != nil {
		l.vlogMu.Unlock()
		t.Fatalf("Append: %v", err)
	}
	if err := w.Flush(); err != nil {
		l.vlogMu.Unlock()
		t.Fatalf("Flush: %v", err)
	}
	l.vlogMu.Unlock()

	var rotatedSyncs atomic.Int64
	var syncedPaths []string
	db.testSyncRotatedValueLogFile = func(f *os.File) error {
		rotatedSyncs.Add(1)
		syncedPaths = append(syncedPaths, filepath.Clean(f.Name()))
		return f.Sync()
	}

	// Rotate under ExternalCommandWAL: must defer syncing the closed segment and
	// parent directory instead of issuing blocking fsyncs during rotation.
	if err := db.rotateValueLogLocked(l); err != nil {
		t.Fatalf("rotateValueLogLocked: %v", err)
	}
	if got := rotatedSyncs.Load(); got != 0 {
		t.Fatalf("expected 0 rotated file syncs during rotation, got %d", got)
	}
	expectedFileID, err := valuelog.EncodeFileID(uint32(l.id), uint32(initialSeq))
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	l.vlogMu.Lock()
	gotDeferredPath := l.vlogUnsyncedRotatedPaths[expectedFileID]
	gotDirPending := l.vlogDirSyncPending
	gotSyncPending := l.vlogSyncPending.Load()
	l.vlogMu.Unlock()
	if filepath.Clean(gotDeferredPath) != filepath.Clean(initialPath) {
		t.Fatalf("expected deferred rotated path %q for fileID %d, got %q", initialPath, expectedFileID, gotDeferredPath)
	}
	if !gotDirPending {
		t.Fatalf("expected vlogDirSyncPending=true after deferred rotation")
	}
	if !gotSyncPending {
		t.Fatalf("expected vlogSyncPending=true after deferred rotation")
	}

	// Checkpoint durability boundary must sync the deferred rotated segment and
	// clear the pending state so a second checkpoint does not re-sync it.
	if err := db.checkpointFlushValueLogLanes(); err != nil {
		t.Fatalf("checkpointFlushValueLogLanes: %v", err)
	}
	if got := rotatedSyncs.Load(); got != 1 {
		t.Fatalf("expected 1 rotated file sync at checkpoint boundary, got %d", got)
	}
	if len(syncedPaths) != 1 || syncedPaths[0] != filepath.Clean(initialPath) {
		t.Fatalf("expected checkpoint to sync %q, got %v", initialPath, syncedPaths)
	}
	l.vlogMu.Lock()
	remaining := len(l.vlogUnsyncedRotatedPaths)
	dirStillPending := l.vlogDirSyncPending
	l.vlogMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected vlogUnsyncedRotatedPaths empty after checkpoint, got %d", remaining)
	}
	if dirStillPending {
		t.Fatalf("expected vlogDirSyncPending=false after checkpoint")
	}

	if err := db.checkpointFlushValueLogLanes(); err != nil {
		t.Fatalf("second checkpointFlushValueLogLanes: %v", err)
	}
	if got := rotatedSyncs.Load(); got != 1 {
		t.Fatalf("expected no duplicate rotated file sync on second checkpoint, got %d", got)
	}
}

func TestRotateValueLogSyncsImmediatelyWithoutExternalCommandWAL(t *testing.T) {
	dir := t.TempDir()
	backend := NewMockBackend()
	db, err := Open(dir, backend, Options{
		ExternalCommandWAL:       false,
		RelaxedSync:              false,
		FlushThreshold:           1 << 20,
		ValueLogPointerThreshold: 1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	l := &db.lanes[0]
	l.vlogMu.Lock()
	if err := db.ensureValueLogWriterMuHeld(l); err != nil {
		l.vlogMu.Unlock()
		t.Fatalf("ensureValueLogWriterMuHeld: %v", err)
	}
	if _, err := l.vlog.Append(0, nil, 1, []byte("payload-sync-rotate")); err != nil {
		l.vlogMu.Unlock()
		t.Fatalf("Append: %v", err)
	}
	l.vlogMu.Unlock()

	if err := db.rotateValueLogLocked(l); err != nil {
		t.Fatalf("rotateValueLogLocked: %v", err)
	}
	l.vlogMu.Lock()
	deferredCount := len(l.vlogUnsyncedRotatedPaths)
	dirPending := l.vlogDirSyncPending
	l.vlogMu.Unlock()
	if deferredCount != 0 || dirPending {
		t.Fatalf("expected immediate rotation sync without ExternalCommandWAL, got deferred=%d dirPending=%v", deferredCount, dirPending)
	}
}

func TestRotateValueLogDeferredSyncSurvivesInterveningSyncAppend(t *testing.T) {
	dir := t.TempDir()
	backend := NewMockBackend()
	db, err := Open(dir, backend, Options{
		ExternalCommandWAL:       true,
		RelaxedSync:              false,
		FlushThreshold:           1 << 20,
		ValueLogPointerThreshold: 1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	l := &db.lanes[0]
	l.vlogMu.Lock()
	if err := db.ensureValueLogWriterMuHeld(l); err != nil {
		l.vlogMu.Unlock()
		t.Fatalf("ensureValueLogWriterMuHeld: %v", err)
	}
	initialPath := l.vlogPath
	if _, err := l.vlog.Append(0, nil, 1, []byte("payload-before-rotate")); err != nil {
		l.vlogMu.Unlock()
		t.Fatalf("Append: %v", err)
	}
	if err := l.vlog.Flush(); err != nil {
		l.vlogMu.Unlock()
		t.Fatalf("Flush: %v", err)
	}
	l.vlogMu.Unlock()

	var rotatedSyncs atomic.Int64
	var syncedPaths []string
	db.testSyncRotatedValueLogFile = func(f *os.File) error {
		rotatedSyncs.Add(1)
		syncedPaths = append(syncedPaths, filepath.Clean(f.Name()))
		return f.Sync()
	}

	if err := db.rotateValueLogLocked(l); err != nil {
		t.Fatalf("rotateValueLogLocked: %v", err)
	}

	// Perform an intervening synchronous append on the new active segment.
	// This clears vlogDirty and vlogSyncPending on the active writer, but MUST
	// NOT mask the deferred rotated segment / directory sync at checkpoint.
	if _, _, err := db.appendValueLogOne(l, 0, nil, 2, []byte("payload-after-rotate-sync"), journalDurabilitySync); err != nil {
		t.Fatalf("appendValueLogOne(journalDurabilitySync): %v", err)
	}
	if l.vlogDirty.Load() || l.vlogSyncPending.Load() {
		t.Fatalf("expected active writer flags clean after journalDurabilitySync, got dirty=%v syncPending=%v", l.vlogDirty.Load(), l.vlogSyncPending.Load())
	}
	if !l.vlogDeferredRotationSyncPending.Load() {
		t.Fatalf("expected vlogDeferredRotationSyncPending=true after intervening sync append")
	}
	if !db.hasDirtyValueLogLanes() {
		t.Fatalf("expected hasDirtyValueLogLanes()=true while deferred rotation sync is pending")
	}
	if got := rotatedSyncs.Load(); got != 0 {
		t.Fatalf("expected 0 rotated syncs before checkpoint, got %d", got)
	}

	// Checkpoint must still drain the deferred rotated segment and directory sync
	// even though the active writer is clean.
	if err := db.checkpointFlushValueLogLanes(); err != nil {
		t.Fatalf("checkpointFlushValueLogLanes: %v", err)
	}
	if got := rotatedSyncs.Load(); got != 1 {
		t.Fatalf("expected 1 rotated sync at checkpoint after intervening sync append, got %d", got)
	}
	if len(syncedPaths) != 1 || syncedPaths[0] != filepath.Clean(initialPath) {
		t.Fatalf("expected checkpoint to sync %q, got %v", initialPath, syncedPaths)
	}
	l.vlogMu.Lock()
	remaining := len(l.vlogUnsyncedRotatedPaths)
	dirStillPending := l.vlogDirSyncPending
	l.vlogMu.Unlock()
	if remaining != 0 || dirStillPending || l.vlogDeferredRotationSyncPending.Load() {
		t.Fatalf("expected deferred rotation state cleared after checkpoint, got remaining=%d dirPending=%v atomicPending=%v", remaining, dirStillPending, l.vlogDeferredRotationSyncPending.Load())
	}
	if db.hasDirtyValueLogLanes() {
		t.Fatalf("expected hasDirtyValueLogLanes()=false after checkpoint drained deferred rotation")
	}
}
