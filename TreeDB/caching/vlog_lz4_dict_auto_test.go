package caching

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/snissn/compress/zstd"
	"github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/dictdb"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

func TestVlogCompressionSelector_AutoThroughputSelectsLZ4Dict(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	s.dwellBytes = 0
	s.exploreBytes = 0

	// Baseline off throughput = 1.0 raw byte/ns.
	s.observe(vlogWriteOff, valuelog.BlockCodecSnappy, 1024, 1024, 1024, false)
	// Plain block LZ4: moderate ratio (0.58), good throughput (1.35).
	for i := 0; i < 6; i++ {
		s.observe(vlogWriteBlock, valuelog.BlockCodecLZ4, 1024, 594, 758, false)
	}
	// ZSTD-dict: best ratio (0.25), slower throughput (1.05).
	for i := 0; i < 6; i++ {
		s.observe(vlogWriteDict, valuelog.BlockCodecSnappy, 1024, 256, 975, false)
	}
	// LZ4-dict: strong ratio (0.35), much faster throughput (1.80) due to fast LZ4 encode + smaller I/O.
	for i := 0; i < 6; i++ {
		s.observe(vlogWriteDictLZ4, valuelog.BlockCodecLZ4, 1024, 358, 569, false)
	}

	mode, codec, probe := s.choose(true, 1024, 1024)
	if probe {
		t.Fatalf("unexpected probe")
	}
	if mode != vlogWriteDictLZ4 || codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("AutoThroughput expected vlogWriteDictLZ4/LZ4, got mode=%v codec=%v", mode, codec)
	}
	snap := s.snapshot()
	if snap.framesByCandidate[vlogAutoCandidateDictLZ4] != 6 {
		t.Fatalf("expected 6 dict_lz4 frames in snapshot, got %d", snap.framesByCandidate[vlogAutoCandidateDictLZ4])
	}
	if vlogAutoCandidateDictLZ4.suffix() != "dict_lz4" {
		t.Fatalf("unexpected suffix %q", vlogAutoCandidateDictLZ4.suffix())
	}
}

func TestVlogCompressionSelector_AutoSizeSelectsZSTDDict(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoSize, 0, 0)
	s.dwellBytes = 0
	s.exploreBytes = 0

	s.observe(vlogWriteOff, valuelog.BlockCodecSnappy, 1024, 1024, 1024, false)
	for i := 0; i < 6; i++ {
		s.observe(vlogWriteBlock, valuelog.BlockCodecLZ4, 1024, 594, 758, false)
		s.observe(vlogWriteDictLZ4, valuelog.BlockCodecLZ4, 1024, 358, 569, false)
		s.observe(vlogWriteDict, valuelog.BlockCodecSnappy, 1024, 226, 975, false)
	}

	mode, _, probe := s.choose(true, 1024, 1024)
	if probe {
		t.Fatalf("unexpected probe")
	}
	if mode != vlogWriteDict {
		t.Fatalf("AutoSize expected vlogWriteDict (ZSTD-dict), got mode=%v", mode)
	}

	// Probe switch guard: a faster but larger LZ4-dict probe must NOT steal AutoSize from ZSTD-dict.
	s.observe(vlogWriteDictLZ4, valuelog.BlockCodecLZ4, 1024, 358, 400, true)
	mode, _, _ = s.choose(true, 1024, 1024)
	if mode != vlogWriteDict {
		t.Fatalf("AutoSize should stay on smaller ZSTD-dict after faster LZ4-dict probe, got mode=%v", mode)
	}
}

func TestVlogCompressionSelector_AutoBalancedAdaptsBetweenLZ4DictAndZSTDDict(t *testing.T) {
	// Case 1: LZ4-dict captures most of ZSTD-dict's ratio at much higher throughput -> picks LZ4-dict.
	s1 := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s1.dwellBytes = 0
	s1.exploreBytes = 0
	s1.observe(vlogWriteOff, valuelog.BlockCodecSnappy, 1024, 1024, 1024, false)
	for i := 0; i < 6; i++ {
		s1.observe(vlogWriteDictLZ4, valuelog.BlockCodecLZ4, 1024, 358, 465, false) // ratio 0.35, tp 2.20
		s1.observe(vlogWriteDict, valuelog.BlockCodecSnappy, 1024, 307, 930, false) // ratio 0.30, tp 1.10
	}
	if mode, _, _ := s1.choose(true, 1024, 1024); mode != vlogWriteDictLZ4 {
		t.Fatalf("AutoBalanced case 1 expected vlogWriteDictLZ4, got mode=%v", mode)
	}

	// Case 2: ZSTD-dict has a huge entropy ratio advantage -> picks ZSTD-dict.
	s2 := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s2.dwellBytes = 0
	s2.exploreBytes = 0
	s2.observe(vlogWriteOff, valuelog.BlockCodecSnappy, 1024, 1024, 1024, false)
	for i := 0; i < 6; i++ {
		s2.observe(vlogWriteDictLZ4, valuelog.BlockCodecLZ4, 1024, 491, 680, false) // ratio 0.48, tp 1.50
		s2.observe(vlogWriteDict, valuelog.BlockCodecSnappy, 1024, 184, 930, false) // ratio 0.18, tp 1.10
	}
	if mode, _, _ := s2.choose(true, 1024, 1024); mode != vlogWriteDict {
		t.Fatalf("AutoBalanced case 2 expected vlogWriteDict, got mode=%v", mode)
	}
}

func TestVlogCompressionSelector_DictLZ4FallsBackWhenDictUnavailable(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	s.dwellBytes = 0
	s.exploreBytes = 0
	s.currentCandidate = vlogAutoCandidateDictLZ4

	mode, _, _ := s.choose(false, 1024, 1024)
	if isVlogWriteDictMode(mode) {
		t.Fatalf("expected non-dict fallback when dictAvailable=false, got mode=%v", mode)
	}
}

func TestCachingDB_AutoLZ4DictEndToEndAndStats(t *testing.T) {
	maindbDir := t.TempDir()

	const valueCount = 128
	values := make([][]byte, valueCount)
	var history bytes.Buffer
	for i := 0; i < valueCount; i++ {
		v := []byte(fmt.Sprintf(`{"$type":"app.bsky.feed.post","createdAt":"2026-04-01T12:00:%02d.000Z","langs":["en"],"did":"did:plc:%08x","text":"lz4-dict caching e2e test record %06d with repeated json schema keys and content"}`, i%60, i*2654435761, i))
		values[i] = v
		if history.Len() < 32<<10 {
			history.Write(v)
		}
	}
	dict, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       1,
		Contents: values,
		History:  history.Bytes(),
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil || len(dict) == 0 {
		t.Fatalf("BuildDict: %v", err)
	}

	backend, err := db.Open(db.Options{Dir: maindbDir})
	if err != nil {
		t.Fatalf("open maindb: %v", err)
	}
	store := dictdb.New(backend)
	ctx := context.Background()
	dictID, err := store.PutDictBytes(ctx, dict)
	if err != nil {
		_ = backend.Close()
		t.Fatalf("PutDictBytes: %v", err)
	}
	if err := store.SetCurrent(ctx, dictID); err != nil {
		_ = backend.Close()
		t.Fatalf("SetCurrent: %v", err)
	}
	cached, err := Open(maindbDir, backend, Options{
		FlushThreshold:           8 << 20,
		ValueLogPointerThreshold: 64,
		ValueLogCompression:      uint8(vlogCompressionAuto),
		ValueLogAutoPolicy:       uint8(vlogAutoThroughput),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("open cached: %v", err)
	}
	cached.SetDictStore(store)

	// Warm each lane's selector with realistic throughput-favoring LZ4-dict
	// metrics so AutoThroughput selects vlogWriteDictLZ4 on the real write path.
	for i := range cached.lanes {
		s := cached.lanes[i].vlogCompressionSelector
		if s == nil {
			continue
		}
		s.mu.Lock()
		s.dwellBytes = 0
		s.exploreBytes = 0
		s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
		s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.72, throughput: 1.20, samples: 8}
		s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.65, throughput: 1.30, samples: 8}
		s.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.30, throughput: 1.05, samples: 8}
		s.metrics[vlogAutoCandidateDictLZ4] = vlogCandidateMetrics{ratio: 0.36, throughput: 1.85, samples: 8}
		s.currentCandidate = vlogAutoCandidateDictLZ4
		s.mu.Unlock()
	}

	b := cached.NewBatch()
	for i, val := range values {
		key := []byte(fmt.Sprintf("k%06d", i))
		if err := b.Set(key, val); err != nil {
			_ = b.Close()
			_ = cached.Close()
			t.Fatalf("batch Set: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		_ = cached.Close()
		t.Fatalf("batch WriteSync: %v", err)
	}
	_ = b.Close()
	if err := cached.Checkpoint(); err != nil {
		_ = cached.Close()
		t.Fatalf("Checkpoint: %v", err)
	}

	stats := cached.Stats()
	autoFrames, _ := strconv.ParseUint(stats["treedb.cache.vlog_auto.frames.dict_lz4"], 10, 64)
	modeFrames, _ := strconv.ParseUint(stats["treedb.cache.vlog_write_mode.frames.dict_lz4"], 10, 64)
	if autoFrames == 0 || modeFrames == 0 {
		_ = cached.Close()
		t.Fatalf("expected dict_lz4 frames in stats, got auto=%d write_mode=%d", autoFrames, modeFrames)
	}

	// Verify reads before reopen.
	for i, want := range values {
		key := []byte(fmt.Sprintf("k%06d", i))
		got, err := cached.Get(key)
		if err != nil {
			_ = cached.Close()
			t.Fatalf("Get(%s): %v", key, err)
		}
		if !bytes.Equal(got, want) {
			_ = cached.Close()
			t.Fatalf("Get(%s) mismatch", key)
		}
	}
	if err := cached.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify all LZ4-dict frames read back cleanly from disk.
	backend2, err := db.Open(db.Options{Dir: maindbDir})
	if err != nil {
		t.Fatalf("reopen maindb: %v", err)
	}
	store2 := dictdb.New(backend2)
	cached2, err := Open(maindbDir, backend2, Options{
		FlushThreshold:           8 << 20,
		ValueLogPointerThreshold: 64,
		ValueLogCompression:      uint8(vlogCompressionAuto),
		ValueLogAutoPolicy:       uint8(vlogAutoThroughput),
	})
	if err != nil {
		_ = backend2.Close()
		t.Fatalf("reopen cached: %v", err)
	}
	defer func() { _ = cached2.Close() }()
	cached2.SetDictStore(store2)

	for i, want := range values {
		key := []byte(fmt.Sprintf("k%06d", i))
		got, err := cached2.Get(key)
		if err != nil {
			t.Fatalf("reopen Get(%s): %v", key, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("reopen Get(%s) mismatch", key)
		}
	}
}

func TestCachingDB_COWBTreeDisablesLZ4DictAndReadsCleanly(t *testing.T) {
	maindbDir := t.TempDir()

	const valueCount = 64
	values := make([][]byte, valueCount)
	var history bytes.Buffer
	for i := 0; i < valueCount; i++ {
		v := []byte(fmt.Sprintf(`{"$type":"app.bsky.feed.post","createdAt":"2026-04-01T12:00:%02d.000Z","langs":["en"],"did":"did:plc:%08x","text":"cow_btree dict gate test record %06d with repeated json schema keys and content"}`, i%60, i*2654435761, i))
		values[i] = v
		if history.Len() < 32<<10 {
			history.Write(v)
		}
	}
	dict, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       1,
		Contents: values,
		History:  history.Bytes(),
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil || len(dict) == 0 {
		t.Fatalf("BuildDict: %v", err)
	}

	backend, err := db.Open(db.Options{Dir: maindbDir})
	if err != nil {
		t.Fatalf("open maindb: %v", err)
	}
	store := dictdb.New(backend)
	ctx := context.Background()
	dictID, err := store.PutDictBytes(ctx, dict)
	if err != nil {
		_ = backend.Close()
		t.Fatalf("PutDictBytes: %v", err)
	}
	if err := store.SetCurrent(ctx, dictID); err != nil {
		_ = backend.Close()
		t.Fatalf("SetCurrent: %v", err)
	}
	cached, err := Open(maindbDir, backend, Options{
		MemtableMode:             "cow_btree",
		DisableWAL:               true,
		AllowUnsafe:              true,
		FlushThreshold:           8 << 20,
		ValueLogPointerThreshold: 64,
		ValueLogCompression:      uint8(vlogCompressionAuto),
		ValueLogAutoPolicy:       uint8(vlogAutoThroughput),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("open cached cow_btree: %v", err)
	}
	defer func() { _ = cached.Close() }()
	cached.SetDictStore(store)

	for i := range cached.lanes {
		s := cached.lanes[i].vlogCompressionSelector
		if s == nil {
			continue
		}
		if !s.disableDictLZ4 {
			t.Fatalf("expected cow_btree lane %d selector to disable dict_lz4", i)
		}
	}

	b := cached.NewBatch()
	for i, val := range values {
		key := []byte(fmt.Sprintf("k%06d", i))
		if err := b.Set(key, val); err != nil {
			_ = b.Close()
			t.Fatalf("batch Set: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("batch WriteSync: %v", err)
	}
	_ = b.Close()
	if err := cached.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	stats := cached.Stats()
	if got := stats["treedb.cache.vlog_write_mode.frames.dict_lz4"]; got != "0" {
		t.Fatalf("expected cow_btree to emit 0 dict_lz4 frames, got %q", got)
	}
	for i, want := range values {
		key := []byte(fmt.Sprintf("k%06d", i))
		got, err := cached.Get(key)
		if err != nil {
			t.Fatalf("cow_btree Get(%s): %v", key, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("cow_btree Get(%s) mismatch", key)
		}
	}
}
