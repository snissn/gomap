package treedb_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

const (
	leafVlogZSTDInitialKeys     = 1000
	leafVlogZSTDPostCkptKeys    = 200
	leafVlogZSTDPayloadTemplate = `{"kind":"commit","collection":"app.bsky.feed.post","operation":"create","did":"did:plc:leafvlogzstd%04d","text":"repeated compressible payload for outer leaf zstd durability verification %06d"}`
	leafVlogZSTDCrashHelperEnv  = "TREEDB_LEAF_VLOG_ZSTD_CRASH_HELPER"
	leafVlogZSTDCrashDirEnv     = "TREEDB_LEAF_VLOG_ZSTD_CRASH_DIR"
	leafVlogZSTDCrashModeEnv    = "TREEDB_LEAF_VLOG_ZSTD_CRASH_MODE"
)

func leafVlogZSTDOptions(mode, dir string) treedb.Options {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.FlushThreshold = 256 << 10
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.DisableBackgroundPrune = true
	if mode == "explicit_block_zstd" {
		opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockZSTD
		opts.ValueLog.AllowOuterLeafZSTD = true
	}
	return opts
}

func countLeafVlogCodecs(t *testing.T, rootDir string) (zstdFrames, lz4Frames int, segPaths []string) {
	t.Helper()
	leafDir := db.LeafLogDirPath(filepath.Join(rootDir, "maindb"))
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		leafDir = db.LeafLogDirPath(rootDir)
		entries, err = os.ReadDir(leafDir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", leafDir, err)
		}
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		p := filepath.Join(leafDir, e.Name())
		segPaths = append(segPaths, p)
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", p, err)
		}
		off := 0
		for off+valuelog.HeaderSize <= len(data) {
			valLen := int(binary.LittleEndian.Uint32(data[off+16 : off+20]))
			recEnd := off + valuelog.HeaderSize + valLen
			if valLen < valuelog.FrameHeaderSize || recEnd > len(data) {
				break
			}
			flags := data[off+valuelog.HeaderSize+1]
			codec := valuelog.BlockCodec(data[off+valuelog.HeaderSize+3])
			if flags&valuelog.FrameFlagCompressed != 0 {
				switch codec {
				case valuelog.BlockCodecZSTD:
					zstdFrames++
				case valuelog.BlockCodecLZ4:
					lz4Frames++
				}
			}
			off = recEnd
		}
	}
	return zstdFrames, lz4Frames, segPaths
}

func verifyAllKeys(t *testing.T, d *treedb.DB, expected map[string][]byte) {
	t.Helper()
	for k, want := range expected {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) mismatch: got len=%d want len=%d", k, len(got), len(want))
		}
	}
	it, err := d.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	defer it.Close()
	seen := 0
	for ; it.Valid(); it.Next() {
		k := string(it.Key())
		want, ok := expected[k]
		if !ok {
			t.Fatalf("Iterator saw unexpected key %q", k)
		}
		if !bytes.Equal(it.Value(), want) {
			t.Fatalf("Iterator(%q) mismatch: got len=%d want len=%d", k, len(it.Value()), len(want))
		}
		seen++
	}
	if err := it.Error(); err != nil {
		t.Fatalf("Iterator error: %v", err)
	}
	if seen != len(expected) {
		t.Fatalf("Iterator count=%d want %d", seen, len(expected))
	}
}

func TestHelperLeafVlogZSTDCrashWriter(t *testing.T) {
	if os.Getenv(leafVlogZSTDCrashHelperEnv) != "1" {
		t.Skip("subprocess crash helper")
	}
	dir := os.Getenv(leafVlogZSTDCrashDirEnv)
	mode := os.Getenv(leafVlogZSTDCrashModeEnv)
	if dir == "" || mode == "" {
		t.Fatal("missing crash helper env")
	}
	d, err := treedb.Open(leafVlogZSTDOptions(mode, dir))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	b := d.NewBatch()
	for i := 0; i < leafVlogZSTDInitialKeys; i++ {
		k := fmt.Sprintf("leaf/zstd/%06d", i)
		v := []byte(fmt.Sprintf(leafVlogZSTDPayloadTemplate, i%16, i))
		if err := b.Set([]byte(k), v); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync(initial): %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Write a post-checkpoint durable batch, then exit abruptly without Close
	// to simulate an unclean crash with durable WAL records awaiting replay.
	b2 := d.NewBatch()
	for i := leafVlogZSTDInitialKeys; i < leafVlogZSTDInitialKeys+leafVlogZSTDPostCkptKeys; i++ {
		k := fmt.Sprintf("leaf/zstd/%06d", i)
		v := []byte(fmt.Sprintf(leafVlogZSTDPayloadTemplate, i%16, i))
		if err := b2.Set([]byte(k), v); err != nil {
			t.Fatalf("Set(post-checkpoint %d): %v", i, err)
		}
	}
	if err := b2.WriteSync(); err != nil {
		t.Fatalf("WriteSync(post-checkpoint): %v", err)
	}
	if err := b2.Close(); err != nil {
		t.Fatalf("batch2 Close: %v", err)
	}
	os.Exit(0)
}

func TestLeafVlogZSTD_DurabilityDurable_ReopenCrashRecoveryAndIntegrity(t *testing.T) {
	modes := []string{
		"command_wal_durable_auto",
		"explicit_block_zstd",
	}

	expected := make(map[string][]byte, leafVlogZSTDInitialKeys+leafVlogZSTDPostCkptKeys)
	for i := 0; i < leafVlogZSTDInitialKeys+leafVlogZSTDPostCkptKeys; i++ {
		k := fmt.Sprintf("leaf/zstd/%06d", i)
		expected[k] = []byte(fmt.Sprintf(leafVlogZSTDPayloadTemplate, i%16, i))
	}

	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()

			// 1. Subprocess writes initial batch, checkpoints (producing ZSTD leaf_vlog
			//    segments), writes a post-checkpoint durable batch, and exits abruptly.
			cmd := exec.Command(os.Args[0], "-test.run=^TestHelperLeafVlogZSTDCrashWriter$")
			cmd.Env = append(os.Environ(),
				leafVlogZSTDCrashHelperEnv+"=1",
				leafVlogZSTDCrashDirEnv+"="+dir,
				leafVlogZSTDCrashModeEnv+"="+mode,
			)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("crash helper failed: %v\n%s", err, out)
			}

			// 2. Verify outer-leaf pages in leaf_vlog used the expected codec:
			//    command_wal_durable_auto defaults to live LZ4 (AllowOuterLeafZSTD=false),
			//    while explicit_block_zstd opts live outer-leaf flushes into ZSTD.
			zstdFrames, lz4Frames, segPaths := countLeafVlogCodecs(t, dir)
			if mode == "command_wal_durable_auto" {
				if lz4Frames == 0 || zstdFrames != 0 {
					t.Fatalf("leaf_vlog codecs after checkpoint: zstd=%d lz4=%d segs=%d, want zstd=0 and lz4>0", zstdFrames, lz4Frames, len(segPaths))
				}
			} else if zstdFrames == 0 || lz4Frames != 0 {
				t.Fatalf("leaf_vlog codecs after checkpoint: zstd=%d lz4=%d segs=%d, want zstd>0 and lz4=0", zstdFrames, lz4Frames, len(segPaths))
			}

			// 3. Crash-recovery Open with IntegrityVerify must recover both
			//    checkpointed ZSTD leaf_vlog data and post-checkpoint durable WAL data.
			opts := leafVlogZSTDOptions(mode, dir)
			opts.ValueLog.ReadIntegrity = treedb.IntegrityVerify
			recovered, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("Crash recovery Open: %v", err)
			}
			verifyAllKeys(t, recovered, expected)
			if err := recovered.Checkpoint(); err != nil {
				_ = recovered.Close()
				t.Fatalf("Checkpoint after recovery: %v", err)
			}
			if err := recovered.Close(); err != nil {
				t.Fatalf("Close after recovery: %v", err)
			}

			// 4. Clean reopen with IntegrityVerify.
			reopened, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("Clean reopen: %v", err)
			}
			verifyAllKeys(t, reopened, expected)
			if err := reopened.Close(); err != nil {
				t.Fatalf("Clean reopen Close: %v", err)
			}

			// 5. Read-integrity corruption test: flip a byte in-place inside a ZSTD
			//    leaf_vlog segment payload (preserving inode identity) and verify
			//    IntegrityVerify detects the corruption on Open or Get.
			_, _, currentSegs := countLeafVlogCodecs(t, dir)
			if len(currentSegs) == 0 {
				t.Fatalf("expected non-empty leaf_vlog segments")
			}
			targetSeg := currentSegs[len(currentSegs)-1]
			f, err := os.OpenFile(targetSeg, os.O_RDWR, 0)
			if err != nil {
				t.Fatalf("OpenFile(%s): %v", targetSeg, err)
			}
			info, err := f.Stat()
			if err != nil {
				_ = f.Close()
				t.Fatalf("Stat(%s): %v", targetSeg, err)
			}
			flipOffset := int64(valuelog.HeaderSize + valuelog.FrameHeaderSize + 4)
			if info.Size() <= flipOffset+1 {
				_ = f.Close()
				t.Fatalf("leaf_vlog segment too small to corrupt: size=%d", info.Size())
			}
			var b [1]byte
			if _, err := f.ReadAt(b[:], flipOffset); err != nil {
				_ = f.Close()
				t.Fatalf("ReadAt(%s): %v", targetSeg, err)
			}
			b[0] ^= 0xFF
			if _, err := f.WriteAt(b[:], flipOffset); err != nil {
				_ = f.Close()
				t.Fatalf("WriteAt(%s): %v", targetSeg, err)
			}
			if err := f.Sync(); err != nil {
				_ = f.Close()
				t.Fatalf("Sync(%s): %v", targetSeg, err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("Close(%s): %v", targetSeg, err)
			}

			corruptDB, err := treedb.Open(opts)
			if err != nil {
				// Detecting corruption during Open is valid.
				return
			}
			defer corruptDB.Close()

			sawErr := false
			for i := 0; i < leafVlogZSTDInitialKeys+leafVlogZSTDPostCkptKeys; i++ {
				k := fmt.Sprintf("leaf/zstd/%06d", i)
				if _, err := corruptDB.Get([]byte(k)); err != nil {
					sawErr = true
					break
				}
			}
			if !sawErr {
				t.Fatalf("expected IntegrityVerify read error after corrupting ZSTD leaf_vlog segment %s", targetSeg)
			}
		})
	}
}
