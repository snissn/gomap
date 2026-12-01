package collections

import (
	"bytes"
	"errors"
	"os"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func TestWriteColumnAssetStreamToManagerChecksumParityAndRollback(t *testing.T) {
	rootDir := t.TempDir()
	cfg := ColumnStoreConfig{
		AssetManager: &ColumnAssetManagerConfig{
			Kind:              ColumnAssetManagerValueLogShaped,
			IsolatedNamespace: true,
			Namespace:         "stream-test",
		},
	}

	// 1. Mid-stream error on a newly created segment removes the orphan file.
	boom := errors.New("injected stream failure")
	_, err := writeColumnAssetStreamToManager(rootDir, cfg, ColumnAssetKindQueryReadyBase, 1, 1, func(rw ColumnAssetStreamReadWriter) (int64, error) {
		if _, werr := rw.WriteAt([]byte("partial-orphan-bytes"), 0); werr != nil {
			return 0, werr
		}
		return 0, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("expected boom error, got %v", err)
	}
	segPath, err := columnAssetSegmentPath(rootDir, ColumnAssetRef{
		Kind:       ColumnAssetKindQueryReadyBase,
		Namespace:  cfg.AssetManager.Namespace,
		Generation: 1,
		PartID:     1,
		FileID:     columnAssetM12ASegmentFileID,
	})
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	if _, statErr := os.Stat(segPath); !os.IsNotExist(statErr) {
		t.Fatalf("newly created segment should be removed on stream error, statErr=%v", statErr)
	}

	// 2. Successful multi-chunk stream matches page.Checksum(payload) exactly.
	payload := bytes.Repeat([]byte("TreeDB-Streaming-QRBG-Payload-0123456789!"), 20000) // ~820 KiB (> 256 KiB chunk)
	ref, err := writeColumnAssetStreamToManager(rootDir, cfg, ColumnAssetKindQueryReadyBase, 2, 1, func(rw ColumnAssetStreamReadWriter) (int64, error) {
		const step = 65536
		for off := 0; off < len(payload); off += step {
			end := min(off+step, len(payload))
			if _, werr := rw.WriteAt(payload[off:end], int64(off)); werr != nil {
				return 0, werr
			}
		}
		return int64(len(payload)), nil
	})
	if err != nil {
		t.Fatalf("writeColumnAssetStreamToManager success: %v", err)
	}
	if got, want := ref.Checksum, page.Checksum(payload); got != want {
		t.Fatalf("stream checksum=0x%x want page.Checksum=0x%x", got, want)
	}
	if got, want := ref.Length, int64(len(payload)); got != want {
		t.Fatalf("stream length=%d want %d", got, want)
	}
	infoBefore, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("stat segment after success: %v", err)
	}

	// 3. Mid-stream error appending to an existing segment truncates cleanly back to rollbackOffset.
	_, err = writeColumnAssetStreamToManager(rootDir, cfg, ColumnAssetKindQueryReadyBase, 3, 1, func(rw ColumnAssetStreamReadWriter) (int64, error) {
		if _, werr := rw.WriteAt(bytes.Repeat([]byte("x"), 16384), 0); werr != nil {
			return 0, werr
		}
		return 0, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("expected boom error on existing segment, got %v", err)
	}
	infoAfter, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("stat segment after rollback: %v", err)
	}
	if infoAfter.Size() != infoBefore.Size() {
		t.Fatalf("existing segment size after rollback=%d want %d", infoAfter.Size(), infoBefore.Size())
	}
}
