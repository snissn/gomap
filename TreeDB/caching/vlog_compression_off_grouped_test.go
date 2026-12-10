package caching

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/limits"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

func vlogOffGroupedJSONValue(i int, targetLen int) []byte {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, `{"id":%d,"type":"event","status":"active","region":"us-west-2","payload":"`, i)
	const pattern = "abcdefghijklmnopqrstuvwxyz0123456789_-:"
	for buf.Len()+2 < targetLen {
		buf.WriteByte(pattern[(i+buf.Len())%len(pattern)])
	}
	buf.WriteString(`"}`)
	b := buf.Bytes()
	if len(b) > targetLen {
		b = b[:targetLen]
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func vlogOffGroupedDirBytes(tb testing.TB, dir string) int64 {
	tb.Helper()
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return 0
	} else if err != nil {
		tb.Fatalf("stat %s: %v", dir, err)
	}
	var total int64
	if err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info == nil || info.IsDir() {
			return nil
		}
		total += info.Size()
		return nil
	}); err != nil {
		tb.Fatalf("walk %s: %v", dir, err)
	}
	return total
}

func TestVlogCompressionOff_ChooseRawWriteK_UsesGroupedFrames(t *testing.T) {
	t.Run("wal_off_non_leaf_uses_max_frame_k", func(t *testing.T) {
		db := &DB{
			valueLogCompressionMode: uint8(vlogCompressionOff),
			disableJournal:          true,
		}
		if got := db.chooseValueLogRawWriteK(&lane{}, 256, 256, false, false); got != valuelog.MaxFrameK {
			t.Fatalf("wal-off non-leaf raw K=%d, want %d", got, valuelog.MaxFrameK)
		}
	})

	t.Run("wal_off_live_leaf_log_clamps_to_leaf_cap", func(t *testing.T) {
		db := &DB{
			valueLogCompressionMode:    uint8(vlogCompressionOff),
			disableJournal:             true,
			indexOuterLeavesInValueLog: true,
			leafLog:                    lane{id: leafLogLaneID},
		}
		if got := db.chooseValueLogRawWriteK(&db.leafLog, 256, 4096, false, false); got != leafLogBlockMaxK {
			t.Fatalf("live leaf-log raw K=%d, want %d", got, leafLogBlockMaxK)
		}
	})

	t.Run("durable_non_leaf_respects_byte_target_while_coalescing", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			valSize int
			target  int
			wantK   int
		}{
			{name: "256B_4KiB_target", valSize: 256, target: 4096, wantK: 16},
			{name: "128B_4KiB_target", valSize: 128, target: 4096, wantK: 32},
			{name: "256B_32KiB_target", valSize: 256, target: 32 << 10, wantK: 128},
			{name: "4096B_4KiB_target", valSize: 4096, target: 4096, wantK: 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db := &DB{
					valueLogCompressionMode:  uint8(vlogCompressionOff),
					valueLogBlockTargetBytes: tc.target,
				}
				if got := db.chooseValueLogRawWriteK(&lane{}, 256, tc.valSize, false, false); got != tc.wantK {
					t.Fatalf("durable non-leaf raw K=%d, want %d", got, tc.wantK)
				}
			})
		}
	})

	t.Run("explicit_current_k_override_is_respected", func(t *testing.T) {
		db := &DB{
			valueLogCompressionMode: uint8(vlogCompressionOff),
			disableJournal:          true,
		}
		db.valueLogDictCurrentK.Store(2)
		if got := db.chooseValueLogRawWriteK(&lane{}, 256, 256, false, false); got != 2 {
			t.Fatalf("explicit valueLogDictCurrentK raw K=%d, want 2", got)
		}
	})

	t.Run("256KiB_clamped_by_4MiB_payload_ceiling", func(t *testing.T) {
		db := &DB{
			valueLogCompressionMode: uint8(vlogCompressionOff),
			disableJournal:          true,
		}
		const valSize = 256 << 10
		if got := db.chooseValueLogRawWriteK(&lane{}, 128, valSize, false, false); got != 16 {
			t.Fatalf("256KiB wal-off raw K=%d, want 16", got)
		}
	})

	t.Run("large_values_clamped_to_max_record_size", func(t *testing.T) {
		db := &DB{
			valueLogCompressionMode: uint8(vlogCompressionOff),
			disableJournal:          true,
		}
		const valSize = 1 << 20
		got := db.chooseValueLogRawWriteK(&lane{}, 128, valSize, false, false)
		if got <= 1 {
			t.Fatalf("expected grouped raw K > 1 for 1MiB values, got %d", got)
		}
		encoded := int64(valuelog.HeaderSize+valuelog.FrameHeaderSize+4) + int64(got)*(int64(valSize)+12)
		if limits.MaxRecordSize > 0 && encoded > limits.MaxRecordSize {
			t.Fatalf("raw K=%d produces %dB frame > MaxRecordSize=%d", got, encoded, limits.MaxRecordSize)
		}
	})

	t.Run("external_command_wal_respects_byte_target", func(t *testing.T) {
		db := &DB{
			valueLogCompressionMode:  uint8(vlogCompressionOff),
			valueLogBlockTargetBytes: 4096,
			disableJournal:           true,
			externalCommandWAL:       true,
		}
		if got := db.chooseValueLogRawWriteK(&lane{}, 256, 256, false, false); got != 16 {
			t.Fatalf("command-wal non-leaf raw K=%d, want 16", got)
		}
	})
}

func TestVlogCompressionOff_LargeBatchRespectsMaxRecordSize(t *testing.T) {
	dir := t.TempDir()
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("encode file id: %v", err)
	}
	path := valuelog.SegmentPath(dir, fileID)
	writer, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	defer writer.Close()

	db := &DB{
		closeCh:                 make(chan struct{}),
		valueLogCompressionMode: uint8(vlogCompressionOff),
		disableJournal:          true,
		lanes:                   []lane{{id: 0, vlog: writer}},
	}

	const (
		numRecords = 128
		valSize    = 1 << 20
	)
	// Reuse two distinct 1 MiB payloads so the test keeps memory footprint small
	// while still exceeding limits.MaxRecordSize (64 MiB) across 128 records.
	payloadA := bytes.Repeat([]byte("A"), valSize)
	payloadB := bytes.Repeat([]byte("B"), valSize)
	records := make([]valuelog.Record, numRecords)
	for i := range records {
		v := payloadA
		if i%2 == 1 {
			v = payloadB
		}
		records[i] = valuelog.Record{RID: uint64(i + 1), Value: v}
	}

	ptrs, err := db.appendValueLog(&db.lanes[0], 0, nil, records, journalDurabilityFlush)
	if err != nil {
		t.Fatalf("appendValueLog(128x1MiB) failed: %v", err)
	}
	defer putValueLogPtrs(ptrs)
	if err := writer.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}

	mgr, err := valuelog.NewManager(dir)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer mgr.Close()

	for _, idx := range []int{0, 62, 63, 64, numRecords - 1} {
		got, err := mgr.ReadAppend(ptrs[idx], nil)
		if err != nil {
			t.Fatalf("read record %d: %v", idx, err)
		}
		if !bytes.Equal(got, records[idx].Value) {
			t.Fatalf("record %d payload mismatch: got len=%d want len=%d", idx, len(got), len(records[idx].Value))
		}
	}
}

func TestVlogCompressionOff_GroupedFrames_ReopenGCCompactVerify(t *testing.T) {
	for _, tc := range []struct {
		name         string
		forcePtr     bool
		ptrThreshold int
	}{
		{name: "outer_leaf_256B", forcePtr: false, ptrThreshold: 0},
		{name: "value_vlog_force_ptr_256B", forcePtr: true, ptrThreshold: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			openPair := func() (*DB, *backenddb.DB) {
				backend, err := backenddb.Open(backenddb.Options{
					Dir:                        dir,
					IndexOuterLeavesInValueLog: true,
					KeepRecent:                 1,
					ValueLog: backenddb.ValueLogOptions{
						Compression:      backenddb.ValueLogCompressionOff,
						ReadIntegrity:    backenddb.IntegrityVerify,
						ForcePointers:    tc.forcePtr,
						PointerThreshold: tc.ptrThreshold,
					},
				})
				if err != nil {
					t.Fatalf("open backend: %v", err)
				}
				db, err := Open(dir, backend, Options{
					IndexOuterLeavesInValueLog: true,
					ValueLogCompression:        uint8(vlogCompressionOff),
					ForceValueLogPointers:      tc.forcePtr,
					ValueLogPointerThreshold:   tc.ptrThreshold,
					DisableWAL:                 true,
					AllowUnsafe:                true,
					RelaxedSync:                true,
				})
				if err != nil {
					_ = backend.Close()
					t.Fatalf("open caching: %v", err)
				}
				return db, backend
			}

			const numKeys = 2000
			keys := make([][]byte, numKeys)
			vals := make([][]byte, numKeys)
			for i := 0; i < numKeys; i++ {
				k := make([]byte, 16)
				copy(k[:8], "voff-k--")
				binary.BigEndian.PutUint64(k[8:], uint64(i))
				keys[i] = k
				vals[i] = vlogOffGroupedJSONValue(i, 256)
			}

			db, _ := openPair()
			wb := db.NewBatch()
			for i := 0; i < numKeys; i++ {
				if err := wb.Set(keys[i], vals[i]); err != nil {
					t.Fatalf("set %d: %v", i, err)
				}
			}
			if err := wb.Write(); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := wb.Close(); err != nil {
				t.Fatalf("close batch: %v", err)
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("checkpoint: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}

			// Verify grouped uncompressed frames were written on disk.
			checkDir := filepath.Join(dir, "leaf_vlog")
			if tc.forcePtr {
				checkDir = filepath.Join(dir, "value_vlog")
			}
			entries, err := os.ReadDir(checkDir)
			if err != nil {
				t.Fatalf("readdir %s: %v", checkDir, err)
			}
			groupedMultiRecordFrames := 0
			var firstSegPath string
			for _, e := range entries {
				if e.IsDir() || filepath.Ext(e.Name()) != ".log" {
					continue
				}
				p := filepath.Join(checkDir, e.Name())
				data, err := os.ReadFile(p)
				if err != nil {
					t.Fatalf("read segment %s: %v", p, err)
				}
				if len(data) == 0 {
					continue
				}
				if firstSegPath == "" {
					firstSegPath = p
				}
				for off := 0; off+valuelog.HeaderSize <= len(data); {
					size := int(binary.LittleEndian.Uint32(data[off+16 : off+20]))
					if off+valuelog.HeaderSize+size > len(data) {
						t.Fatalf("truncated record in %s at %d", p, off)
					}
					payload := data[off+valuelog.HeaderSize : off+valuelog.HeaderSize+size]
					if data[off+5]&recordFlagGroupedTest != 0 {
						if payload[1]&1 != 0 {
							t.Fatalf("unexpected compressed frame in %s at %d with ValueLogCompressionOff", p, off)
						}
						_, _, offsets, _, err := valuelog.DecodeFrame(payload)
						if err != nil {
							t.Fatalf("decode raw grouped frame: %v", err)
						}
						if len(offsets)-1 > 1 {
							groupedMultiRecordFrames++
						}
					}
					off += valuelog.HeaderSize + size
				}
			}
			if groupedMultiRecordFrames == 0 {
				t.Fatalf("expected multi-record grouped uncompressed frames in %s, got 0", checkDir)
			}

			// Reopen and verify all keys/values with IntegrityVerify enabled.
			db, backend := openPair()
			for i := 0; i < numKeys; i++ {
				got, err := db.Get(keys[i])
				if err != nil {
					t.Fatalf("reopen get %d: %v", i, err)
				}
				if !bytes.Equal(got, vals[i]) {
					t.Fatalf("reopen value mismatch at %d", i)
				}
			}

			// Delete half the keys, checkpoint, run ValueLogGC and CompactStorage.
			wb = db.NewBatch()
			for i := 0; i < numKeys/2; i++ {
				if err := wb.Delete(keys[i]); err != nil {
					t.Fatalf("delete %d: %v", i, err)
				}
			}
			if err := wb.Write(); err != nil {
				t.Fatalf("delete write: %v", err)
			}
			if err := wb.Close(); err != nil {
				t.Fatalf("delete close batch: %v", err)
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("post-delete checkpoint: %v", err)
			}
			if _, err := backend.ValueLogGC(context.Background(), backenddb.ValueLogGCOptions{}); err != nil {
				t.Fatalf("ValueLogGC: %v", err)
			}
			if _, err := backend.CompactStorage(context.Background(), backenddb.CompactStorageOptions{
				Mode: backenddb.CompactStorageFull,
			}); err != nil {
				t.Fatalf("CompactStorage: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close after compact: %v", err)
			}

			// Reopen after GC + CompactStorage and verify surviving + deleted keys.
			db, _ = openPair()
			for i := 0; i < numKeys/2; i++ {
				got, err := db.Get(keys[i])
				if err != nil {
					t.Fatalf("post-compact deleted get %d: %v", i, err)
				}
				if got != nil {
					t.Fatalf("post-compact key %d should be deleted", i)
				}
			}
			for i := numKeys / 2; i < numKeys; i++ {
				got, err := db.Get(keys[i])
				if err != nil {
					t.Fatalf("post-compact live get %d: %v", i, err)
				}
				if !bytes.Equal(got, vals[i]) {
					t.Fatalf("post-compact live value mismatch at %d", i)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close before corruption check: %v", err)
			}

			// Corrupt a persisted raw grouped frame byte and confirm IntegrityVerify catches it.
			entries, err = os.ReadDir(checkDir)
			if err != nil {
				t.Fatalf("readdir for corruption check: %v", err)
			}
			corruptedPath := ""
			for _, e := range entries {
				if e.IsDir() || filepath.Ext(e.Name()) != ".log" {
					continue
				}
				p := filepath.Join(checkDir, e.Name())
				data, err := os.ReadFile(p)
				if err != nil || len(data) < valuelog.HeaderSize+32 {
					continue
				}
				data[len(data)-1] ^= 0xff
				if err := os.WriteFile(p, data, 0600); err != nil {
					t.Fatalf("write corrupted segment: %v", err)
				}
				corruptedPath = p
				break
			}
			if corruptedPath == "" {
				t.Fatalf("no non-empty segment found in %s for corruption check", checkDir)
			}
			backendCorrupt, err := backenddb.Open(backenddb.Options{
				Dir:                        dir,
				IndexOuterLeavesInValueLog: true,
				KeepRecent:                 1,
				ValueLog: backenddb.ValueLogOptions{
					Compression:      backenddb.ValueLogCompressionOff,
					ReadIntegrity:    backenddb.IntegrityVerify,
					ForcePointers:    tc.forcePtr,
					PointerThreshold: tc.ptrThreshold,
				},
			})
			if err != nil {
				if !errors.Is(err, valuelog.ErrCorrupt) {
					t.Fatalf("unexpected backend open error on corrupted segment: %v", err)
				}
				return
			}
			db, err = Open(dir, backendCorrupt, Options{
				IndexOuterLeavesInValueLog: true,
				ValueLogCompression:        uint8(vlogCompressionOff),
				ForceValueLogPointers:      tc.forcePtr,
				ValueLogPointerThreshold:   tc.ptrThreshold,
				DisableWAL:                 true,
				AllowUnsafe:                true,
				RelaxedSync:                true,
			})
			if err != nil {
				_ = backendCorrupt.Close()
				if !errors.Is(err, valuelog.ErrCorrupt) {
					t.Fatalf("unexpected caching open error on corrupted segment: %v", err)
				}
				return
			}
			defer db.Close()
			sawCorrupt := false
			for i := numKeys / 2; i < numKeys; i++ {
				_, err := db.Get(keys[i])
				if err != nil {
					if errors.Is(err, valuelog.ErrCorrupt) {
						sawCorrupt = true
						break
					}
					t.Fatalf("unexpected error reading corrupted segment at %d: %v", i, err)
				}
			}
			if !sawCorrupt {
				t.Fatalf("expected valuelog.ErrCorrupt after corrupting %s", corruptedPath)
			}
		})
	}
}

func BenchmarkVlogCompressionOff_Insert100k256BJSON(b *testing.B) {
	const (
		numKeys   = 100_000
		batchSize = 1000
		valSize   = 256
	)
	keys := make([][]byte, numKeys)
	vals := make([][]byte, numKeys)
	state := uint64(0x9e3779b97f4a7c15)
	for i := 0; i < numKeys; i++ {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		k := make([]byte, 21)
		copy(k[:5], "call-")
		binary.BigEndian.PutUint64(k[5:13], state)
		binary.BigEndian.PutUint64(k[13:21], uint64(i))
		keys[i] = k
		vals[i] = vlogOffGroupedJSONValue(i, valSize)
	}

	modes := []struct {
		name         string
		compression  backenddb.ValueLogCompressionMode
		codec        backenddb.ValueLogBlockCodec
		disableWAL   bool
		forcePtr     bool
		ptrThreshold int
	}{
		{
			name:        "BlockLZ4_Fast",
			compression: backenddb.ValueLogCompressionBlock,
			codec:       backenddb.ValueLogBlockLZ4,
			disableWAL:  true,
		},
		{
			name:        "Off_Fast",
			compression: backenddb.ValueLogCompressionOff,
			codec:       backenddb.ValueLogBlockLZ4,
			disableWAL:  true,
		},
		{
			name:         "BlockLZ4_ForcePtr",
			compression:  backenddb.ValueLogCompressionBlock,
			codec:        backenddb.ValueLogBlockLZ4,
			disableWAL:   true,
			forcePtr:     true,
			ptrThreshold: 1,
		},
		{
			name:         "Off_ForcePtr",
			compression:  backenddb.ValueLogCompressionOff,
			codec:        backenddb.ValueLogBlockLZ4,
			disableWAL:   true,
			forcePtr:     true,
			ptrThreshold: 1,
		},
	}

	for _, tc := range modes {
		b.Run(tc.name, func(b *testing.B) {
			var totalLeafVlogBytes int64
			var totalValueVlogBytes int64
			var totalElapsed time.Duration
			b.ReportAllocs()
			for iter := 0; iter < b.N; iter++ {
				b.StopTimer()
				dir := b.TempDir()
				backend, err := backenddb.Open(backenddb.Options{
					Dir:                            dir,
					IndexOuterLeavesInValueLog:     true,
					LeafPrefixCompression:          true,
					IndexColumnarLeaves:            true,
					IndexPackedValuePtr:            true,
					IndexInternalPrefixCompression: true,
					IndexInternalCompactChildRefs:  true,
					IndexShortestSeparators:        true,
					KeepRecent:                     1,
					ValueLog: backenddb.ValueLogOptions{
						Compression:         tc.compression,
						BlockCodec:          tc.codec,
						CurrentWritableMmap: tc.disableWAL,
						ForcePointers:       tc.forcePtr,
						PointerThreshold:    tc.ptrThreshold,
					},
				})
				if err != nil {
					b.Fatalf("open backend: %v", err)
				}
				db, err := Open(dir, backend, Options{
					IndexOuterLeavesInValueLog:  true,
					ValueLogCompression:         uint8(tc.compression),
					ValueLogBlockCodec:          uint8(tc.codec),
					ValueLogCurrentWritableMmap: tc.disableWAL,
					ForceValueLogPointers:       tc.forcePtr,
					ValueLogPointerThreshold:    tc.ptrThreshold,
					DisableWAL:                  tc.disableWAL,
					AllowUnsafe:                 tc.disableWAL,
					RelaxedSync:                 tc.disableWAL,
				})
				if err != nil {
					_ = backend.Close()
					b.Fatalf("open caching: %v", err)
				}
				start := time.Now()
				b.StartTimer()
				for i := 0; i < numKeys; i += batchSize {
					end := i + batchSize
					if end > numKeys {
						end = numKeys
					}
					wb := db.NewBatch()
					for j := i; j < end; j++ {
						if err := wb.Set(keys[j], vals[j]); err != nil {
							b.Fatalf("batch set: %v", err)
						}
					}
					if err := wb.Write(); err != nil {
						b.Fatalf("batch write: %v", err)
					}
					if err := wb.Close(); err != nil {
						b.Fatalf("batch close: %v", err)
					}
				}
				if err := db.Checkpoint(); err != nil {
					b.Fatalf("checkpoint: %v", err)
				}
				b.StopTimer()
				totalElapsed += time.Since(start)
				totalLeafVlogBytes += vlogOffGroupedDirBytes(b, filepath.Join(dir, "leaf_vlog"))
				totalValueVlogBytes += vlogOffGroupedDirBytes(b, filepath.Join(dir, "value_vlog"))
				if err := db.Close(); err != nil {
					b.Fatalf("close: %v", err)
				}
			}
			b.ReportMetric(float64(totalElapsed.Milliseconds())/float64(b.N), "ms/100k")
			b.ReportMetric(float64(totalLeafVlogBytes)/float64(b.N)/(1024*1024), "leaf_vlog_MiB")
			b.ReportMetric(float64(totalValueVlogBytes)/float64(b.N)/(1024*1024), "value_vlog_MiB")
		})
	}
}

func BenchmarkVlogCompressionOff_AppendBatch256B(b *testing.B) {
	const (
		batchSize = 256
		valSize   = 256
	)
	records := make([]valuelog.Record, batchSize)
	for i := range records {
		records[i] = valuelog.Record{
			RID:   uint64(i + 1),
			Value: vlogOffGroupedJSONValue(i, valSize),
		}
	}

	cases := []struct {
		name       string
		mode       vlogCompressionMode
		codec      valuelog.BlockCodec
		disableWAL bool
	}{
		{name: "BlockLZ4_WALOff", mode: vlogCompressionBlock, codec: valuelog.BlockCodecLZ4, disableWAL: true},
		{name: "Off_WALOff", mode: vlogCompressionOff, codec: valuelog.BlockCodecLZ4, disableWAL: true},
		{name: "BlockLZ4_WALOn", mode: vlogCompressionBlock, codec: valuelog.BlockCodecLZ4, disableWAL: false},
		{name: "Off_WALOn", mode: vlogCompressionOff, codec: valuelog.BlockCodecLZ4, disableWAL: false},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			clock := valuelog.NewVirtualClock(time.Unix(0, 0))
			sink := &valuelog.VirtualSink{Clock: clock}
			fileID, _ := valuelog.EncodeFileID(0, 1)
			writer := valuelog.NewWriterWithSink(sink, fileID)
			writer.SetEncodeSampleStride(0)

			db := &DB{
				closeCh:                 make(chan struct{}),
				valueLogCompressionMode: uint8(tc.mode),
				valueLogBlockCodec:      tc.codec,
				disableJournal:          tc.disableWAL,
				valueLogAutotuneOptions: valuelog.AutotuneOptions{
					Mode: valuelog.AutotuneOff,
				},
				lanes: []lane{{id: 0, vlog: writer}},
			}

			ptrs, err := db.appendValueLog(&db.lanes[0], 0, nil, records, journalDurabilityNone)
			if err != nil {
				b.Fatalf("warm appendValueLog: %v", err)
			}
			putValueLogPtrs(ptrs)

			b.ReportAllocs()
			b.SetBytes(batchSize * valSize)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ptrs, err := db.appendValueLog(&db.lanes[0], 0, nil, records, journalDurabilityNone)
				if err != nil {
					b.Fatalf("appendValueLog: %v", err)
				}
				putValueLogPtrs(ptrs)
			}
		})
	}
}
