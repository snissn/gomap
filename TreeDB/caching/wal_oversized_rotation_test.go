package caching

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
)

func newTestWALLaneForOversizedRotation(t *testing.T, maxSegBytes int64) (*DB, *lane) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, commitLogName(0, 1))
	w, err := commitlog.NewWriterWithOptions(path, commitlog.Options{
		MaxSegmentSize: commitlog.EffectiveMaxFrameSize(maxSegBytes),
		LaneID:         0,
		SegmentID:      1,
	})
	if err != nil {
		t.Fatalf("NewWriterWithOptions: %v", err)
	}
	t.Cleanup(func() {
		if w != nil {
			_ = w.Close()
		}
	})
	l := &lane{
		id:      0,
		wal:     w,
		walSeq:  1,
		walPath: path,
	}
	db := &DB{
		dir:                dir,
		walMaxSegmentBytes: maxSegBytes,
		relaxedSync:        true,
	}
	return db, l
}

func TestFlushWALRequests_OversizedRotationAccountsTrailingRequests(t *testing.T) {
	t.Parallel()

	const maxSegBytes = 64 << 10

	oversizedReq := walWriteRequest{
		records: []commitlog.Record{
			{
				Op:    commitlog.OpSetInline,
				Key:   []byte("oversized-key"),
				Value: bytes.Repeat([]byte("x"), 80<<10),
			},
		},
	}
	ordinaryReq := walWriteRequest{
		records: []commitlog.Record{
			{
				Op:    commitlog.OpSetInline,
				Key:   []byte("small-key"),
				Value: []byte("small-val"),
			},
		},
	}

	t.Run("oversized_followed_by_ordinary", func(t *testing.T) {
		db, l := newTestWALLaneForOversizedRotation(t, maxSegBytes)
		if err := db.flushWALRequests(l, []walWriteRequest{oversizedReq, ordinaryReq}); err != nil {
			t.Fatalf("flushWALRequests: %v", err)
		}
		if l.walSeq != 2 {
			t.Fatalf("walSeq=%d want 2 after post-oversized rotation", l.walSeq)
		}
		if got := l.walClosedBytes.Load(); got <= maxSegBytes {
			t.Fatalf("walClosedBytes=%d want > %d for closed oversized segment", got, maxSegBytes)
		}
		activeSize := l.wal.Size()
		if activeSize <= 0 {
			t.Fatalf("active WAL size=%d want > 0 for trailing ordinary request", activeSize)
		}
		if got := l.walLiveBytes.Load(); got != activeSize {
			t.Fatalf("walLiveBytes=%d want active WAL size %d", got, activeSize)
		}
	})

	t.Run("oversized_last_in_group", func(t *testing.T) {
		db, l := newTestWALLaneForOversizedRotation(t, maxSegBytes)
		if err := db.flushWALRequests(l, []walWriteRequest{oversizedReq}); err != nil {
			t.Fatalf("flushWALRequests: %v", err)
		}
		if l.walSeq != 2 {
			t.Fatalf("walSeq=%d want 2 after post-oversized rotation", l.walSeq)
		}
		if got := l.walClosedBytes.Load(); got <= maxSegBytes {
			t.Fatalf("walClosedBytes=%d want > %d for closed oversized segment", got, maxSegBytes)
		}
		if got := l.wal.Size(); got != 0 {
			t.Fatalf("active WAL size=%d want 0 after trailing rotation", got)
		}
		if got := l.walLiveBytes.Load(); got != 0 {
			t.Fatalf("walLiveBytes=%d want 0 after trailing rotation", got)
		}
	})

	t.Run("ordinary_oversized_ordinary", func(t *testing.T) {
		db, l := newTestWALLaneForOversizedRotation(t, maxSegBytes)
		if err := db.flushWALRequests(l, []walWriteRequest{ordinaryReq, oversizedReq, ordinaryReq}); err != nil {
			t.Fatalf("flushWALRequests: %v", err)
		}
		if l.walSeq != 3 {
			t.Fatalf("walSeq=%d want 3 after pre- and post-oversized rotations", l.walSeq)
		}
		if got := l.walClosedBytes.Load(); got <= maxSegBytes {
			t.Fatalf("walClosedBytes=%d want > %d for closed segments", got, maxSegBytes)
		}
		activeSize := l.wal.Size()
		if activeSize <= 0 {
			t.Fatalf("active WAL size=%d want > 0 for trailing ordinary request", activeSize)
		}
		if got := l.walLiveBytes.Load(); got != activeSize {
			t.Fatalf("walLiveBytes=%d want active WAL size %d", got, activeSize)
		}
	})
}
