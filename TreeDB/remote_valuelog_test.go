package treedb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

type countingRemoteReader struct {
	data   *bytes.Reader
	reads  atomic.Int64
	bytes  atomic.Int64
	closed atomic.Bool
}

func (c *countingRemoteReader) ReadAt(p []byte, off int64) (int, error) {
	c.reads.Add(1)
	n, err := c.data.ReadAt(p, off)
	c.bytes.Add(int64(n))
	return n, err
}

func (c *countingRemoteReader) Close() error {
	c.closed.Store(true)
	return nil
}

func TestReadOnlyOpenWithRemoteValueLogAndLeafLogSegments(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}
	srcDir := t.TempDir()
	opts := OptionsFor(ProfileDurable, srcDir)
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open RW: %v", err)
	}

	const numKeys = 128
	want := make(map[string][]byte, numKeys)
	b := d.NewBatch()
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("key-%04d", i)
		v := []byte(fmt.Sprintf("val-%04d-%s", i, strings.Repeat("remote-range-payload-", 12)))
		want[k] = v
		if err := b.Set([]byte(k), v); err != nil {
			t.Fatalf("batch Set %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close RW: %v", err)
	}

	// Copy ONLY non-.log files (index.db, format.json, manifests, lenidx) into a
	// fresh destination directory, capturing all leaf_vlog/*.log and
	// value_vlog/*.log bytes exclusively in-memory as RemoteValueLogSegments.
	dstDir := t.TempDir()
	remotePaths := make(map[string]struct{})
	type capturedSeg struct {
		path string
		raw  []byte
	}
	var captured []capturedSeg
	var sawLeafSeg, sawValSeg bool

	err = filepath.WalkDir(srcDir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == srcDir {
			return nil
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if entry.IsDir() {
			if relSlash == "wal" {
				return filepath.SkipDir
			}
			return os.MkdirAll(filepath.Join(dstDir, rel), 0o755)
		}
		base := filepath.Base(relSlash)
		if base == "LOCK" || base == "INIT.LOCK" || strings.HasSuffix(base, ".tmp") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if (strings.HasPrefix(relSlash, "leaf_vlog/") || strings.HasPrefix(relSlash, "value_vlog/")) && strings.HasSuffix(base, ".log") {
			if _, ok := ParseValueLogSegmentFileID(relSlash); ok {
				captured = append(captured, capturedSeg{path: relSlash, raw: raw})
				remotePaths[relSlash] = struct{}{}
				if strings.HasPrefix(relSlash, "leaf_vlog/") {
					sawLeafSeg = true
				} else {
					sawValSeg = true
				}
				return nil
			}
		}
		return os.WriteFile(filepath.Join(dstDir, rel), raw, 0o644)
	})
	if err != nil {
		t.Fatalf("copy index-only tree: %v", err)
	}
	if !sawLeafSeg || !sawValSeg {
		t.Fatalf("expected both leaf_vlog and value_vlog remote segments, got sawLeaf=%v sawVal=%v", sawLeafSeg, sawValSeg)
	}

	makeRemoteSegs := func() ([]RemoteValueLogSegment, []*countingRemoteReader) {
		segs := make([]RemoteValueLogSegment, 0, len(captured))
		rds := make([]*countingRemoteReader, 0, len(captured))
		for _, c := range captured {
			cr := &countingRemoteReader{data: bytes.NewReader(c.raw)}
			rds = append(rds, cr)
			segs = append(segs, RemoteValueLogSegment{
				Path:   c.path,
				Size:   int64(len(c.raw)),
				Reader: cr,
				Closer: cr,
			})
		}
		return segs, rds
	}

	// Verify ZERO .log files exist in dstDir.
	_ = filepath.WalkDir(dstDir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr == nil && !entry.IsDir() && strings.HasSuffix(entry.Name(), ".log") {
			t.Fatalf("unexpected local .log file in index-only destination: %s", path)
		}
		return nil
	})

	if err := db.RebindDurableRootSnapshotLayoutWithRemotePathsV1(context.Background(), dstDir, "", remotePaths); err != nil {
		t.Fatalf("RebindDurableRootSnapshotLayoutWithRemotePathsV1: %v", err)
	}

	// 1. RW open with RemoteSegments must fail closed.
	rwSegs, _ := makeRemoteSegs()
	rwOpts := OptionsFor(ProfileDurable, dstDir)
	rwOpts.ReadOnly = false
	rwOpts.ValueLog.RemoteSegments = rwSegs
	if _, err := Open(rwOpts); err == nil {
		t.Fatal("expected RW Open with RemoteSegments to fail")
	}

	// 2. Truncated remote segment size must fail closed.
	badSegs, _ := makeRemoteSegs()
	badSegs[0].Size = 1
	badOpts := OptionsFor(ProfileDurable, dstDir)
	badOpts.ReadOnly = true
	badOpts.ValueLog.RemoteSegments = badSegs
	if badDB, err := Open(badOpts); err == nil {
		_ = badDB.Close()
		t.Fatal("expected RO Open with truncated RemoteSegment size to fail")
	}

	// 3. RO open with fresh RemoteSegments succeeds with zero .log files on disk.
	remoteSegs, readers := makeRemoteSegs()
	roOpts := OptionsFor(ProfileDurable, dstDir)
	roOpts.ReadOnly = true
	roOpts.ValueLog.RemoteSegments = remoteSegs
	ro, err := Open(roOpts)
	if err != nil {
		t.Fatalf("Open RO with RemoteSegments: %v", err)
	}

	for k, wantVal := range want {
		got, err := ro.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, wantVal) {
			t.Fatalf("Get(%s) mismatch: got %d bytes, want %d bytes", k, len(got), len(wantVal))
		}
	}

	it, err := ro.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	seen := 0
	for ; it.Valid(); it.Next() {
		k := string(it.Key())
		wantVal, ok := want[k]
		if !ok {
			t.Fatalf("Iterator returned unexpected key %q", k)
		}
		if !bytes.Equal(it.Value(), wantVal) {
			t.Fatalf("Iterator value mismatch for %q", k)
		}
		seen++
	}
	if err := it.Error(); err != nil {
		t.Fatalf("Iterator error: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("Iterator Close: %v", err)
	}
	if seen != numKeys {
		t.Fatalf("Iterator saw %d keys, want %d", seen, numKeys)
	}

	for i, cr := range readers {
		if cr.closed.Load() {
			t.Fatalf("remote segment reader %d was closed prematurely before DB.Close()", i)
		}
	}
	if err := ro.Close(); err != nil {
		t.Fatalf("Close RO: %v", err)
	}

	var totalReads, totalBytes int64
	for i, cr := range readers {
		totalReads += cr.reads.Load()
		totalBytes += cr.bytes.Load()
		if !cr.closed.Load() {
			t.Fatalf("remote segment reader %d was not closed on DB.Close()", i)
		}
	}
	if totalReads == 0 || totalBytes == 0 {
		t.Fatalf("expected remote ReadAt traffic, got reads=%d bytes=%d", totalReads, totalBytes)
	}
	t.Logf("verified %d keys over %d remote segments (0 local .log files): %d ReadAt calls, %d bytes read",
		numKeys, len(remoteSegs), totalReads, totalBytes)
}

type capturedRemoteSeg struct {
	path   string
	fileID uint32
	raw    []byte
}

func buildRemoteIndexOnlyFixture(t *testing.T, numKeys int) (dstDir string, captured []capturedRemoteSeg, want map[string][]byte) {
	t.Helper()
	srcDir := t.TempDir()
	opts := OptionsFor(ProfileDurable, srcDir)
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open RW fixture: %v", err)
	}
	want = make(map[string][]byte, numKeys)
	b := d.NewBatch()
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("cold-%04d", i)
		v := []byte(fmt.Sprintf("cold-val-%04d-%s", i, strings.Repeat("remote-cold-payload-", 12)))
		want[k] = v
		if err := b.Set([]byte(k), v); err != nil {
			t.Fatalf("batch Set %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close RW fixture: %v", err)
	}

	dstDir = t.TempDir()
	remotePaths := make(map[string]struct{})
	var sawLeafSeg, sawValSeg bool
	err = filepath.WalkDir(srcDir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == srcDir {
			return nil
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if entry.IsDir() {
			if relSlash == "wal" {
				return filepath.SkipDir
			}
			return os.MkdirAll(filepath.Join(dstDir, rel), 0o755)
		}
		base := filepath.Base(relSlash)
		if base == "LOCK" || base == "INIT.LOCK" || strings.HasSuffix(base, ".tmp") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if (strings.HasPrefix(relSlash, "leaf_vlog/") || strings.HasPrefix(relSlash, "value_vlog/")) && strings.HasSuffix(base, ".log") {
			if fid, ok := ParseValueLogSegmentFileID(relSlash); ok {
				captured = append(captured, capturedRemoteSeg{path: relSlash, fileID: fid, raw: raw})
				remotePaths[relSlash] = struct{}{}
				if strings.HasPrefix(relSlash, "leaf_vlog/") {
					sawLeafSeg = true
				} else {
					sawValSeg = true
				}
				return nil
			}
		}
		return os.WriteFile(filepath.Join(dstDir, rel), raw, 0o644)
	})
	if err != nil {
		t.Fatalf("copy index-only fixture: %v", err)
	}
	if !sawLeafSeg || !sawValSeg {
		t.Fatalf("expected both leaf_vlog and value_vlog remote segments, got sawLeaf=%v sawVal=%v", sawLeafSeg, sawValSeg)
	}
	if err := db.RebindDurableRootSnapshotLayoutWithRemotePathsV1(context.Background(), dstDir, "", remotePaths); err != nil {
		t.Fatalf("RebindDurableRootSnapshotLayoutWithRemotePathsV1: %v", err)
	}
	return dstDir, captured, want
}

func makeCapturedRemoteSegs(captured []capturedRemoteSeg) ([]RemoteValueLogSegment, []*countingRemoteReader) {
	segs := make([]RemoteValueLogSegment, 0, len(captured))
	rds := make([]*countingRemoteReader, 0, len(captured))
	for _, c := range captured {
		cr := &countingRemoteReader{data: bytes.NewReader(c.raw)}
		rds = append(rds, cr)
		segs = append(segs, RemoteValueLogSegment{
			Path:   c.path,
			Size:   int64(len(c.raw)),
			Reader: cr,
			Closer: cr,
		})
	}
	return segs, rds
}

func TestHybridRemoteReadWrite_OpenWriteReopenWALReplayAndFileIDFloor(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}
	dstDir, captured, want := buildRemoteIndexOnlyFixture(t, 96)

	// Record max remote seq per lane so we can assert every local segment starts strictly above it.
	maxRemoteSeqByLane := make(map[uint32]uint32)
	for _, c := range captured {
		lane, seq := valuelog.DecodeFileID(c.fileID)
		if seq > maxRemoteSeqByLane[lane] {
			maxRemoteSeqByLane[lane] = seq
		}
	}

	// 1. Default fail-closed preserved when AllowHybridRemoteReadWrite == false.
	{
		segs, _ := makeCapturedRemoteSegs(captured)
		opts := OptionsFor(ProfileDurable, dstDir)
		opts.ReadOnly = false
		opts.ValueLog.RemoteSegments = segs
		if _, err := Open(opts); err == nil {
			t.Fatal("expected RW Open with AllowHybridRemoteReadWrite=false to fail closed")
		}
	}

	// 2. RemoteColumnAssets fails closed when AllowHybridRemoteReadWrite == false.
	{
		opts := OptionsFor(ProfileDurable, dstDir)
		opts.ReadOnly = false
		opts.ValueLog.AllowHybridRemoteReadWrite = false
		opts.RemoteColumnAssets = []RemoteColumnAsset{{
			Path:   "column_assets/ns/assets/segments/segment-000001.tca",
			Size:   4,
			Reader: bytes.NewReader([]byte("test")),
		}}
		if _, err := Open(opts); err == nil {
			t.Fatal("expected RW Open with RemoteColumnAssets and AllowHybridRemoteReadWrite=false to fail closed")
		}
	}

	// 3. Hybrid RW open + local writes + overwrite & delete of remote cold keys + Checkpoint + reopen.
	segs1, readers1 := makeCapturedRemoteSegs(captured)
	opts1 := OptionsFor(ProfileDurable, dstDir)
	opts1.ReadOnly = false
	opts1.IndexOuterLeavesInValueLog = true
	opts1.ValueLog.PointerThreshold = 64
	opts1.ValueLog.RemoteSegments = segs1
	opts1.ValueLog.AllowHybridRemoteReadWrite = true

	rw, err := Open(opts1)
	if err != nil {
		t.Fatalf("Hybrid RW Open #1: %v", err)
	}

	// Verify cold keys are readable immediately after hybrid RW open.
	for k, wantVal := range want {
		got, err := rw.Get([]byte(k))
		if err != nil {
			t.Fatalf("initial Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, wantVal) {
			t.Fatalf("initial Get(%s) mismatch", k)
		}
	}

	// Mutate: insert fresh hot keys, overwrite some cold keys, delete some cold keys.
	b := rw.NewBatch()
	for i := 0; i < 32; i++ {
		k := fmt.Sprintf("hot-%04d", i)
		v := []byte(fmt.Sprintf("hot-val-%04d-%s", i, strings.Repeat("local-hot-payload-", 12)))
		want[k] = v
		if err := b.Set([]byte(k), v); err != nil {
			t.Fatalf("Set hot %s: %v", k, err)
		}
	}
	for i := 0; i < 16; i++ {
		k := fmt.Sprintf("cold-%04d", i)
		v := []byte(fmt.Sprintf("overwritten-cold-%04d-%s", i, strings.Repeat("new-local-val-", 12)))
		want[k] = v
		if err := b.Set([]byte(k), v); err != nil {
			t.Fatalf("Overwrite cold %s: %v", k, err)
		}
	}
	deletedKeys := make([]string, 0, 16)
	for i := 16; i < 32; i++ {
		k := fmt.Sprintf("cold-%04d", i)
		delete(want, k)
		deletedKeys = append(deletedKeys, k)
		if err := b.Delete([]byte(k)); err != nil {
			t.Fatalf("Delete cold %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync #1: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close #1: %v", err)
	}
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint #1: %v", err)
	}

	// Write a second batch WITHOUT Checkpoint to exercise WAL replay on hybrid RW reopen.
	b2 := rw.NewBatch()
	for i := 32; i < 48; i++ {
		k := fmt.Sprintf("wal-hot-%04d", i)
		v := []byte(fmt.Sprintf("wal-val-%04d-%s", i, strings.Repeat("wal-replay-payload-", 12)))
		want[k] = v
		if err := b2.Set([]byte(k), v); err != nil {
			t.Fatalf("Set wal-hot %s: %v", k, err)
		}
	}
	if err := b2.WriteSync(); err != nil {
		t.Fatalf("WriteSync #2 (pre-reopen WAL): %v", err)
	}
	if err := b2.Close(); err != nil {
		t.Fatalf("batch Close #2: %v", err)
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("Close hybrid RW #1: %v", err)
	}
	for i, cr := range readers1 {
		if !cr.closed.Load() {
			t.Fatalf("remote reader %d not closed after hybrid RW Close #1", i)
		}
	}

	// Verify persistent per-lane FileID floor: every local .log file on disk has seq > maxRemoteSeqByLane[lane].
	var localLogCount int
	err = filepath.WalkDir(dstDir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil || entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			return walkErr
		}
		rel, err := filepath.Rel(dstDir, path)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if !strings.HasPrefix(relSlash, "value_vlog/") && !strings.HasPrefix(relSlash, "leaf_vlog/") {
			return nil
		}
		fid, ok := ParseValueLogSegmentFileID(relSlash)
		if !ok {
			return nil
		}
		localLogCount++
		lane, seq := valuelog.DecodeFileID(fid)
		if maxRemote, hasRemote := maxRemoteSeqByLane[lane]; hasRemote && seq <= maxRemote {
			t.Fatalf("local segment %s (lane=%d seq=%d) did not start strictly above remote floor %d", relSlash, lane, seq, maxRemote)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk local segments: %v", err)
	}
	if localLogCount == 0 {
		t.Fatal("expected at least one newly created local value_vlog or leaf_vlog segment")
	}

	// 4. Reopen in hybrid RW mode: verifies pre-WAL-replay remote wiring + WAL replay parity.
	segs2, readers2 := makeCapturedRemoteSegs(captured)
	opts2 := OptionsFor(ProfileDurable, dstDir)
	opts2.ReadOnly = false
	opts2.IndexOuterLeavesInValueLog = true
	opts2.ValueLog.PointerThreshold = 64
	opts2.ValueLog.RemoteSegments = segs2
	opts2.ValueLog.AllowHybridRemoteReadWrite = true

	rw2, err := Open(opts2)
	if err != nil {
		t.Fatalf("Hybrid RW Reopen #2: %v", err)
	}
	for k, wantVal := range want {
		got, err := rw2.Get([]byte(k))
		if err != nil {
			t.Fatalf("reopen Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, wantVal) {
			t.Fatalf("reopen Get(%s) mismatch", k)
		}
	}
	for _, k := range deletedKeys {
		got, err := rw2.Get([]byte(k))
		if err != nil {
			t.Fatalf("reopen Get(deleted %s): %v", k, err)
		}
		if got != nil {
			t.Fatalf("expected deleted cold key %s to remain absent after reopen, got %d bytes", k, len(got))
		}
	}
	if err := rw2.Close(); err != nil {
		t.Fatalf("Close hybrid RW #2: %v", err)
	}
	for i, cr := range readers2 {
		if !cr.closed.Load() {
			t.Fatalf("remote reader %d not closed after hybrid RW Close #2", i)
		}
	}
}

func TestHybridRemoteReadWrite_ErrSegmentIDRangeAtMaxSeq(t *testing.T) {
	dir := t.TempDir()
	const maxSeq = (1 << 23) - 1 // 8,388,607
	maxFileID, err := valuelog.EncodeFileID(0, maxSeq)
	if err != nil {
		t.Fatalf("EncodeFileID(0, %d): %v", maxSeq, err)
	}
	cr := &countingRemoteReader{data: bytes.NewReader([]byte("placeholder"))}
	opts := OptionsFor(ProfileDurable, dir)
	opts.ReadOnly = false
	opts.ValueLog.AllowHybridRemoteReadWrite = true
	opts.ValueLog.RemoteSegments = []RemoteValueLogSegment{{
		FileID: maxFileID,
		Path:   fmt.Sprintf("value_vlog/value-l0-%06d.log", maxSeq),
		Size:   int64(len("placeholder")),
		Reader: cr,
		Closer: cr,
	}}
	if _, err := Open(opts); !errors.Is(err, valuelog.ErrSegmentIDRange) {
		t.Fatalf("expected ErrSegmentIDRange when remote segment seq == maxSegmentSeq (%d), got: %v", maxSeq, err)
	}
}

func TestHybridRemoteReadWrite_MaintenanceSkipsRemoteSegmentsAndZeroActionableDebt(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}
	dstDir, captured, want := buildRemoteIndexOnlyFixture(t, 64)

	segs, readers := makeCapturedRemoteSegs(captured)
	opts := OptionsFor(ProfileDurable, dstDir)
	opts.ReadOnly = false
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.RemoteSegments = segs
	opts.ValueLog.AllowHybridRemoteReadWrite = true

	rw, err := Open(opts)
	if err != nil {
		t.Fatalf("Hybrid RW Open: %v", err)
	}
	defer func() {
		if rw != nil {
			_ = rw.Close()
		}
	}()

	ctx := context.Background()

	// Immediately after hybrid open — BEFORE deleting any cold keys so remote
	// leaf_vlog and value_vlog segments are still actively referenced —
	// CompactStoragePlan MUST preserve remote leaf generations during manifest
	// reconciliation, succeed cleanly, skip remote generations as immutable,
	// and report 0 actionable remote debt.
	initialPlan, err := rw.CompactStoragePlan(ctx, db.CompactStorageOptions{})
	if err != nil {
		t.Fatalf("initial CompactStoragePlan with still-referenced remote leaf_vlog/value_vlog: %v", err)
	}
	if initialPlan.LeafGenerationPlan.RemoteImmutableSkippedGenerations == 0 || initialPlan.LeafGenerationPlan.RemoteImmutableSkippedBytes == 0 {
		t.Fatalf("expected initial LeafGenerationPlan to report RemoteImmutableSkipped generations/bytes, got %+v", initialPlan.LeafGenerationPlan)
	}
	if initialPlan.LeafGenerationPlan.Admission == "eligible" || initialPlan.RemainingDebt.LeafGCGenerations != 0 || initialPlan.RemainingDebt.LeafPackGenerations != 0 || initialPlan.RemainingDebt.ValueLogGCSegments != 0 || initialPlan.RemainingDebt.ValueLogRewriteSegments != 0 {
		t.Fatalf("expected 0 actionable remote debt on initial CompactStoragePlan, got plan=%+v debt=%+v", initialPlan.LeafGenerationPlan, initialPlan.RemainingDebt)
	}

	// Delete ALL cold keys so every remote segment becomes 100% unreferenced/stale.
	// Maintenance planners and executors MUST still treat remote segments as
	// immutable, skip them, report 0 actionable remote debt, and never delete them.
	b := rw.NewBatch()
	for k := range want {
		if err := b.Delete([]byte(k)); err != nil {
			t.Fatalf("Delete %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync deletes: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close: %v", err)
	}
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	gcStats, err := rw.ValueLogGC(ctx, ValueLogGCOptions{})
	if err != nil {
		t.Fatalf("ValueLogGC: %v", err)
	}
	if gcStats.SegmentsDeleted != 0 || gcStats.SegmentsEligible != 0 {
		t.Fatalf("ValueLogGC unexpectedly targeted remote segments: deleted=%d eligible=%d", gcStats.SegmentsDeleted, gcStats.SegmentsEligible)
	}
	if gcStats.RemoteImmutableSkippedSegments == 0 || gcStats.RemoteImmutableSkippedBytes == 0 {
		t.Fatalf("expected ValueLogGC to report RemoteImmutableSkipped segments/bytes, got segs=%d bytes=%d",
			gcStats.RemoteImmutableSkippedSegments, gcStats.RemoteImmutableSkippedBytes)
	}

	rwStats, err := rw.ValueLogRewriteOnline(ctx, db.ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.01,
		MinSegmentStaleBytes: 1,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if rwStats.RecordsCopied != 0 {
		t.Fatalf("ValueLogRewriteOnline unexpectedly copied records from remote segments: %+v", rwStats)
	}
	if rwStats.RemoteImmutableSkippedSegments == 0 || rwStats.RemoteImmutableSkippedBytes == 0 {
		t.Fatalf("expected ValueLogRewriteOnline to report RemoteImmutableSkipped segments/bytes, got segs=%d bytes=%d",
			rwStats.RemoteImmutableSkippedSegments, rwStats.RemoteImmutableSkippedBytes)
	}

	plan, err := rw.CompactStoragePlan(ctx, db.CompactStorageOptions{})
	if err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	if plan.ValueLogGC.SegmentsEligible != 0 || plan.ValueLogRewritePlan.SegmentsSelected != 0 || plan.LeafGenerationGC.GenerationsEligible != 0 || plan.LeafGenerationPlan.Admission == "eligible" {
		t.Fatalf("CompactStoragePlan reported actionable debt on remote-only segments: vlogGC=%+v vlogRewrite=%+v leafGC=%+v leafPlan=%+v",
			plan.ValueLogGC, plan.ValueLogRewritePlan, plan.LeafGenerationGC, plan.LeafGenerationPlan)
	}
	if plan.RemainingDebt.RemoteImmutableSkippedSegments == 0 || plan.RemainingDebt.RemoteImmutableSkippedBytes == 0 {
		t.Fatalf("expected CompactStoragePlan RemainingDebt to report RemoteImmutableSkipped, got %+v", plan.RemainingDebt)
	}
	if plan.RemainingDebt.ValueLogGCSegments != 0 || plan.RemainingDebt.ValueLogRewriteSegments != 0 || plan.RemainingDebt.LeafGCGenerations != 0 || plan.RemainingDebt.LeafPackGenerations != 0 {
		t.Fatalf("expected 0 actionable remote debt, got %+v", plan.RemainingDebt)
	}

	// CompactStorage execution must succeed without deleting or closing remote readers.
	if _, err := rw.CompactStorage(ctx, db.CompactStorageOptions{}); err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	for i, cr := range readers {
		if cr.closed.Load() {
			t.Fatalf("remote reader %d was closed during maintenance before DB.Close()", i)
		}
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	rw = nil
}

func TestHybridRemoteReadWrite_ExplicitRemoteOnlySourceFileIDsRewriteIsNoOp(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}
	dstDir, captured, _ := buildRemoteIndexOnlyFixture(t, 32)
	var remoteValFileID uint32
	for _, c := range captured {
		if strings.HasPrefix(c.path, "value_vlog/") {
			fid, ok := ParseValueLogSegmentFileID(c.path)
			if ok {
				remoteValFileID = fid
				break
			}
		}
	}
	if remoteValFileID == 0 {
		t.Fatal("expected at least one remote value_vlog segment")
	}

	segs, _ := makeCapturedRemoteSegs(captured)
	opts := OptionsFor(ProfileDurable, dstDir)
	opts.ReadOnly = false
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.RemoteSegments = segs
	opts.ValueLog.AllowHybridRemoteReadWrite = true

	rw, err := Open(opts)
	if err != nil {
		t.Fatalf("Hybrid RW Open: %v", err)
	}
	defer func() { _ = rw.Close() }()

	// Write local mutable values so local value_vlog segments exist.
	b := rw.NewBatch()
	for i := 0; i < 16; i++ {
		if err := b.Set([]byte(fmt.Sprintf("local-hot-%02d", i)), bytes.Repeat([]byte("local-mutable-"), 16)); err != nil {
			t.Fatalf("Set local hot: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Explicitly requesting ONLY the immutable remote FileID must be a no-op
	// and must NOT fall back to rewriting local mutable segments.
	rwStats, err := rw.ValueLogRewriteOnline(context.Background(), db.ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{remoteValFileID},
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(remote-only SourceFileIDs): %v", err)
	}
	if rwStats.RecordsCopied != 0 || rwStats.SourceSegmentsRequested != 0 || rwStats.SegmentsAfter != rwStats.SegmentsBefore {
		t.Fatalf("expected remote-only SourceFileIDs rewrite to be a no-op, got %+v", rwStats)
	}
}

func TestHybridRemoteReadWrite_PendingWALReplayAndStandaloneLeafLogRespectRemoteFloor(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}

	// Scenario A: Pending command-WAL mutation with ZERO local leaf_vlog files on disk.
	// Reopening must seed newReplayInlineAppender from mounted remote maxima before
	// allocating any replay leaf_vlog / value_vlog segment.
	t.Run("pending-command-wal-replay-zero-local-leaf-logs", func(t *testing.T) {
		dstDir, captured, want := buildRemoteIndexOnlyFixture(t, 64)
		maxRemoteSeqByLane := make(map[uint32]uint32)
		for _, c := range captured {
			fid, ok := ParseValueLogSegmentFileID(c.path)
			if !ok {
				t.Fatalf("ParseValueLogSegmentFileID(%q) failed", c.path)
			}
			lane, seq := valuelog.DecodeFileID(fid)
			if seq > maxRemoteSeqByLane[lane] {
				maxRemoteSeqByLane[lane] = seq
			}
		}

		segs1, _ := makeCapturedRemoteSegs(captured)
		opts1 := OptionsFor(ProfileCommandWALDurable, dstDir)
		opts1.ReadOnly = false
		opts1.IndexOuterLeavesInValueLog = true
		opts1.ValueLog.PointerThreshold = 64
		opts1.ValueLog.RemoteSegments = segs1
		opts1.ValueLog.AllowHybridRemoteReadWrite = true
		opts1.BackgroundCheckpointInterval = -1
		opts1.BackgroundCheckpointIdleDuration = -1

		rw, err := Open(opts1)
		if err != nil {
			t.Fatalf("Hybrid RW Open #1: %v", err)
		}

		pendingKey := "pending-wal-key-0001"
		pendingVal := []byte("pending-wal-val-" + strings.Repeat("crash-replay-payload-", 12))
		if err := rw.SetSync([]byte(pendingKey), pendingVal); err != nil {
			_ = rw.Close()
			t.Fatalf("SetSync pending WAL key: %v", err)
		}

		// Capture a crash-consistent copy of dstDir (including wal/, excluding locks)
		// BEFORE Close() so command-WAL replay must run on reopen with zero local leaf_vlog files.
		crashDir := t.TempDir()
		err = filepath.WalkDir(dstDir, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if path == dstDir {
				return nil
			}
			rel, err := filepath.Rel(dstDir, path)
			if err != nil {
				return err
			}
			base := filepath.Base(rel)
			if base == "LOCK" || base == "INIT.LOCK" || strings.HasSuffix(base, ".tmp") {
				return nil
			}
			target := filepath.Join(crashDir, rel)
			if entry.IsDir() {
				return os.MkdirAll(target, 0o755)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			return os.WriteFile(target, raw, 0o644)
		})
		if closeErr := rw.Close(); closeErr != nil {
			t.Fatalf("Close RW #1: %v", closeErr)
		}
		if err != nil {
			t.Fatalf("snapshot crashDir: %v", err)
		}

		// Rebind durable-root snapshot identities in crashDir while preserving remote paths.
		remotePaths := make(map[string]struct{}, len(captured))
		for _, c := range captured {
			remotePaths[c.path] = struct{}{}
		}
		if err := db.RebindDurableRootSnapshotLayoutWithRemotePathsV1(context.Background(), crashDir, "", remotePaths); err != nil {
			t.Fatalf("RebindDurableRootSnapshotLayoutWithRemotePathsV1(crashDir): %v", err)
		}

		// Confirm zero local leaf_vlog/*.log files exist in crashDir prior to replay reopen.
		_ = filepath.WalkDir(filepath.Join(crashDir, "leaf_vlog"), func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr == nil && !entry.IsDir() && strings.HasSuffix(entry.Name(), ".log") {
				t.Fatalf("expected 0 local leaf_vlog .log files before replay reopen, found %s", path)
			}
			return nil
		})

		segs2, _ := makeCapturedRemoteSegs(captured)
		opts2 := OptionsFor(ProfileCommandWALDurable, crashDir)
		opts2.ReadOnly = false
		opts2.IndexOuterLeavesInValueLog = true
		opts2.ValueLog.PointerThreshold = 64
		opts2.ValueLog.RemoteSegments = segs2
		opts2.ValueLog.AllowHybridRemoteReadWrite = true

		rw2, err := Open(opts2)
		if err != nil {
			t.Fatalf("Hybrid RW replay reopen failed: %v", err)
		}
		gotPending, err := rw2.Get([]byte(pendingKey))
		if err != nil {
			_ = rw2.Close()
			t.Fatalf("Get(%s) after replay: %v", pendingKey, err)
		}
		if !bytes.Equal(gotPending, pendingVal) {
			_ = rw2.Close()
			t.Fatalf("Get(%s) mismatch after replay", pendingKey)
		}
		for k, wantVal := range want {
			got, err := rw2.Get([]byte(k))
			if err != nil {
				_ = rw2.Close()
				t.Fatalf("Get(cold %s) after replay: %v", k, err)
			}
			if !bytes.Equal(got, wantVal) {
				_ = rw2.Close()
				t.Fatalf("Get(cold %s) mismatch after replay", k)
			}
		}
		if err := rw2.Close(); err != nil {
			t.Fatalf("Close RW #2: %v", err)
		}

		// Verify every newly created local .log file in crashDir has seq > maxRemoteSeqByLane[lane].
		var localLeafCount int
		_ = filepath.WalkDir(crashDir, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil || entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
				return nil
			}
			rel, err := filepath.Rel(crashDir, path)
			if err != nil {
				return err
			}
			relSlash := filepath.ToSlash(rel)
			fid, ok := ParseValueLogSegmentFileID(relSlash)
			if !ok {
				return nil
			}
			lane, seq := valuelog.DecodeFileID(fid)
			if maxRemote, hasRemote := maxRemoteSeqByLane[lane]; hasRemote && seq <= maxRemote {
				t.Fatalf("replay created local segment %s (lane=%d seq=%d) colliding with remote floor %d", relSlash, lane, seq, maxRemote)
			}
			if lane == valuelog.ReservedLeafLogLaneID {
				localLeafCount++
			}
			return nil
		})
		if localLeafCount == 0 {
			t.Fatal("expected replay reopen to allocate at least one local leaf_vlog segment strictly above remote floor")
		}
	})

	// Scenario B: Direct backend writer installed via NewStandaloneLeafPageLog + SetLeafPageLog
	// must automatically respect the mounted remote leaf_vlog sequence floor.
	t.Run("standalone-leaf-page-log-respects-remote-floor", func(t *testing.T) {
		dstDir, captured, _ := buildRemoteIndexOnlyFixture(t, 64)
		var maxRemoteLeafSeq uint32
		for _, c := range captured {
			fid, ok := ParseValueLogSegmentFileID(c.path)
			if !ok {
				t.Fatalf("ParseValueLogSegmentFileID(%q) failed", c.path)
			}
			lane, seq := valuelog.DecodeFileID(fid)
			if lane == valuelog.ReservedLeafLogLaneID && seq > maxRemoteLeafSeq {
				maxRemoteLeafSeq = seq
			}
		}
		if maxRemoteLeafSeq == 0 {
			t.Fatal("expected at least one remote leaf_vlog segment in fixture")
		}

		segs, _ := makeCapturedRemoteSegs(captured)
		bOpts := OptionsFor(ProfileDurable, dstDir)
		bOpts.ReadOnly = false
		bOpts.IndexOuterLeavesInValueLog = true
		bOpts.ValueLog.PointerThreshold = 64
		bOpts.ValueLog.RemoteSegments = segs
		bOpts.ValueLog.AllowHybridRemoteReadWrite = true
		backend, closeBackend, err := OpenBackend(bOpts)
		if err != nil {
			t.Fatalf("OpenBackend hybrid RW: %v", err)
		}
		leafLog, err := db.NewStandaloneLeafPageLog(dstDir, db.StandaloneLeafPageLogOptions{
			Compression: db.ValueLogCompressionOff,
		})
		if err != nil {
			_ = closeBackend()
			t.Fatalf("NewStandaloneLeafPageLog: %v", err)
		}
		backend.SetLeafPageLog(leafLog)

		if err := backend.SetSync([]byte("standalone-hot-key"), []byte("standalone-hot-val")); err != nil {
			_ = closeBackend()
			_ = leafLog.Close()
			t.Fatalf("backend.SetSync: %v", err)
		}
		if err := closeBackend(); err != nil {
			_ = leafLog.Close()
			t.Fatalf("closeBackend: %v", err)
		}
		if err := leafLog.Close(); err != nil {
			t.Fatalf("leafLog.Close: %v", err)
		}

		var localLeafCount int
		_ = filepath.WalkDir(filepath.Join(dstDir, "leaf_vlog"), func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil || entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
				return nil
			}
			fid, ok := ParseValueLogSegmentFileID("leaf_vlog/" + entry.Name())
			if !ok {
				return nil
			}
			_, seq := valuelog.DecodeFileID(fid)
			if seq <= maxRemoteLeafSeq {
				t.Fatalf("NewStandaloneLeafPageLog allocated leaf segment %s (seq=%d) colliding with remote floor %d", entry.Name(), seq, maxRemoteLeafSeq)
			}
			localLeafCount++
			return nil
		})
		if localLeafCount == 0 {
			t.Fatal("expected NewStandaloneLeafPageLog to create a local leaf_vlog segment strictly above remote floor")
		}
	})
}

func TestHybridRemoteReadWrite_BgStorageMaintainLocalBloatRatioAndNoRemoteSpin(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("durable-root snapshot rebind requires POSIX durable rename and removal namespaces")
	}

	// 1. Direct assessment check: bloatRatio MUST be computed over local mutable
	// bytes only (excluding mounted immutable remote bytes).
	t.Run("assessBgStorageDebt-local-only-bloat-ratio", func(t *testing.T) {
		const remoteBytes = int64(512 << 20) // 512 MiB remote cold store
		// Case A: 0 local reclaimable bytes despite 512 MiB remote skipped -> Band 0.
		convergedPlan := CompactStorageStats{
			Before: []CompactStorageUsage{
				{Name: "index", Bytes: 256 << 10},
				{Name: "value_vlog", Bytes: 128 << 10},
			},
			RemainingDebt: CompactStorageDebt{
				RemoteImmutableSkippedSegments: 16,
				RemoteImmutableSkippedBytes:    remoteBytes,
			},
		}
		a0 := assessBgStorageDebt(convergedPlan, db.CollectionMaintenancePlan{})
		if a0.band != bgStorageBandConverged || a0.bloatRatio != 1.0 || a0.reclaimableBytes != 0 {
			t.Fatalf("expected Band 0 (bloatRatio=1.0) with only remote skipped bytes, got %+v", a0)
		}

		// Case B: 100 KiB local reclaimable out of 384 KiB local mutable -> bloatRatio = 384/284 ~= 1.35 >= 1.25 (Band 2),
		// NOT diluted by the 512 MiB remote cold store.
		bloatedPlan := CompactStorageStats{
			Before: []CompactStorageUsage{
				{Name: "index", Bytes: 256 << 10},
				{Name: "value_vlog", Bytes: 128 << 10},
			},
			RemainingDebt: CompactStorageDebt{
				ValueLogGCSegments:             1,
				ValueLogGCBytes:                100 << 10,
				RemoteImmutableSkippedSegments: 16,
				RemoteImmutableSkippedBytes:    remoteBytes,
			},
		}
		a2 := assessBgStorageDebt(bloatedPlan, db.CollectionMaintenancePlan{})
		if a2.band != bgStorageBandBloated {
			t.Fatalf("expected Band 2 when local mutable bloatRatio>=1.25 despite large remote cold store, got %+v", a2)
		}
		if a2.totalBytes != 384<<10 {
			t.Fatalf("expected totalBytes=%d (local mutable only), got %d", 384<<10, a2.totalBytes)
		}
		if a2.bloatRatio < defaultBgCompactBand2Ratio {
			t.Fatalf("expected bloatRatio >= %.2f, got %.4f", defaultBgCompactBand2Ratio, a2.bloatRatio)
		}
	})

	// 2. End-to-end hybrid RW integration test with autonomous bgStorageMaintainWorker.
	dstDir, captured, want := buildRemoteIndexOnlyFixture(t, 256)
	var totalRemoteBytes int64
	for _, c := range captured {
		totalRemoteBytes += int64(len(c.raw))
	}
	if totalRemoteBytes == 0 {
		t.Fatal("expected non-zero remote cold store bytes")
	}

	segs, readers := makeCapturedRemoteSegs(captured)
	opts := OptionsFor(ProfileCommandWALDurable, dstDir)
	opts.ReadOnly = false
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.Compression = ValueLogCompressionOff
	opts.ValueLog.RemoteSegments = segs
	opts.ValueLog.AllowHybridRemoteReadWrite = true
	opts.BackgroundStorageCompactionInterval = -1 // drive autonomous passes deterministically

	rw, err := Open(opts)
	if err != nil {
		t.Fatalf("Hybrid RW Open: %v", err)
	}
	defer func() {
		if rw != nil {
			_ = rw.Close()
		}
	}()

	ctx := context.Background()
	w := &rw.bgStorageMaintain
	var planCalls atomic.Int64
	w.stateMu.Lock()
	w.planCoreFn = func(ctx context.Context, d *DB, popts CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		return d.CompactStoragePlan(ctx, popts)
	}
	w.stateMu.Unlock()

	// Delete ALL cold keys so every mounted remote segment is 100% unreferenced.
	b := rw.NewBatch()
	for k := range want {
		if err := b.Delete([]byte(k)); err != nil {
			t.Fatalf("Delete cold %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync cold deletes: %v", err)
	}
	_ = b.Close()
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after cold deletes: %v", err)
	}

	// Run autonomous maintenance: at most 1 pass may vacuum local index.db;
	// remote immutable segments must NEVER cause Band-2 spinning.
	for i := 0; i < 3; i++ {
		if _, err := w.runOnceMode(ctx, rw, true); err != nil {
			t.Fatalf("autonomous pass %d after cold deletes: %v", i, err)
		}
		if bgStorageBand(w.lastBand.Load()) == bgStorageBandConverged {
			break
		}
	}
	if gotBand := bgStorageBand(w.lastBand.Load()); gotBand != bgStorageBandConverged {
		t.Fatalf("expected converged Band 0 after deleting all remote cold keys, got band=%d ratioMilli=%d reclaimable=%d",
			gotBand, w.lastBloatRatioMilli.Load(), w.lastReclaimableBytes.Load())
	}
	w.stateMu.Lock()
	latched := w.hasCleanLatch
	w.stateMu.Unlock()
	if !latched {
		t.Fatal("expected 0-I/O clean latch to be armed when only immutable remote segments remain")
	}

	// Next autonomous pass MUST short-circuit via the 0-I/O clean latch (0 plans, 0 compactions).
	plansBeforeIdle := planCalls.Load()
	compactionsBeforeIdle := w.compactions.Load()
	didWork, err := w.runOnceMode(ctx, rw, true)
	if err != nil {
		t.Fatalf("idle autonomous pass: %v", err)
	}
	if didWork {
		t.Fatal("expected idle autonomous pass to do no work")
	}
	if planCalls.Load() != plansBeforeIdle || w.compactions.Load() != compactionsBeforeIdle {
		t.Fatalf("expected 0-I/O clean latch on idle hybrid DB: plans %d->%d, compactions %d->%d",
			plansBeforeIdle, planCalls.Load(), compactionsBeforeIdle, w.compactions.Load())
	}

	// Now create local hot churn: write 4000 inline keys (< PointerThreshold=64)
	// into a local leaf_vlog generation (~256+ KiB), close+reopen to seal that
	// local generation, then delete 3984 of them + Checkpoint so local LeafGCBytes
	// crosses Band 2 (bloatRatio >= 1.25) while remote segments remain immutable.
	inlineVal := bytes.Repeat([]byte("h"), 48)
	hb := rw.NewBatch()
	for i := 0; i < 4000; i++ {
		k := fmt.Sprintf("hot-churn-%05d", i)
		if err := hb.Set([]byte(k), inlineVal); err != nil {
			t.Fatalf("Set hot key %d: %v", i, err)
		}
	}
	if err := hb.WriteSync(); err != nil {
		t.Fatalf("WriteSync hot keys: %v", err)
	}
	_ = hb.Close()
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint hot keys: %v", err)
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("Close to seal local leaf_vlog generation: %v", err)
	}
	rw = nil

	// Reopen in hybrid RW mode so the ~256+ KiB local leaf_vlog generation is sealed.
	segs2, readers2 := makeCapturedRemoteSegs(captured)
	opts2 := OptionsFor(ProfileCommandWALDurable, dstDir)
	opts2.ReadOnly = false
	opts2.IndexOuterLeavesInValueLog = true
	opts2.ValueLog.PointerThreshold = 64
	opts2.ValueLog.Compression = ValueLogCompressionOff
	opts2.ValueLog.RemoteSegments = segs2
	opts2.ValueLog.AllowHybridRemoteReadWrite = true
	opts2.BackgroundStorageCompactionInterval = -1

	rw, err = Open(opts2)
	if err != nil {
		t.Fatalf("Hybrid RW Reopen for local churn: %v", err)
	}
	readers = readers2
	w = &rw.bgStorageMaintain

	// Arm clean latch on the freshly opened session, then delete 3984 hot keys
	// to verify both clean-latch invalidation and Band-2 local reclamation.
	if _, err := w.runOnceMode(ctx, rw, true); err != nil {
		t.Fatalf("pre-delete autonomous pass: %v", err)
	}

	delBatch := rw.NewBatch()
	for i := 16; i < 4000; i++ {
		k := fmt.Sprintf("hot-churn-%05d", i)
		if err := delBatch.Delete([]byte(k)); err != nil {
			t.Fatalf("Delete hot key %d: %v", i, err)
		}
	}
	if err := delBatch.WriteSync(); err != nil {
		t.Fatalf("WriteSync hot deletes: %v", err)
	}
	_ = delBatch.Close()
	if err := rw.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after hot deletes: %v", err)
	}

	// Verify local plan sees actionable local debt and non-zero remote skipped bytes.
	prePlan, err := rw.CompactStoragePlan(ctx, db.CompactStorageOptions{})
	if err != nil {
		t.Fatalf("CompactStoragePlan before local reclaim: %v", err)
	}
	if prePlan.RemainingDebt.RemoteImmutableSkippedSegments == 0 || prePlan.RemainingDebt.RemoteImmutableSkippedBytes == 0 {
		t.Fatalf("expected remote immutable skipped stats, got %+v", prePlan.RemainingDebt)
	}
	preAssess := assessBgStorageDebt(prePlan, db.CollectionMaintenancePlan{})
	if preAssess.band != bgStorageBandBloated {
		t.Fatalf("expected Band 2 on local hot churn, got assessment=%+v debt=%+v before=%+v", preAssess, prePlan.RemainingDebt, prePlan.Before)
	}

	// Autonomous pass MUST invalidate clean latch and reclaim local mutable debt.
	compactionsBeforeChurn := w.compactions.Load()
	didWork, err = w.runOnceMode(ctx, rw, true)
	if err != nil {
		t.Fatalf("autonomous pass after local hot churn: %v", err)
	}
	if !didWork || w.compactions.Load() <= compactionsBeforeChurn {
		t.Fatalf("expected autonomous compaction to reclaim local hot debt, didWork=%v compactions=%d->%d",
			didWork, compactionsBeforeChurn, w.compactions.Load())
	}

	// Verify surviving local hot keys remain intact and remote readers were NOT closed.
	for i := 0; i < 16; i++ {
		k := fmt.Sprintf("hot-churn-%05d", i)
		got, err := rw.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s) after local compaction: %v", k, err)
		}
		if !bytes.Equal(got, inlineVal) {
			t.Fatalf("Get(%s) payload mismatch after local compaction", k)
		}
	}
	for i, cr := range readers {
		if cr.closed.Load() {
			t.Fatalf("mounted remote reader %d was closed during local compaction", i)
		}
	}

	// Subsequent autonomous pass must converge back to Band 0 and re-arm clean latch.
	for i := 0; i < 2; i++ {
		if _, err := w.runOnceMode(ctx, rw, true); err != nil {
			t.Fatalf("post-reclaim autonomous pass %d: %v", i, err)
		}
		if bgStorageBand(w.lastBand.Load()) == bgStorageBandConverged {
			break
		}
	}
	if gotBand := bgStorageBand(w.lastBand.Load()); gotBand != bgStorageBandConverged {
		t.Fatalf("expected Band 0 after reclaiming local hot churn, got band=%d ratioMilli=%d reclaimable=%d",
			gotBand, w.lastBloatRatioMilli.Load(), w.lastReclaimableBytes.Load())
	}

	if err := rw.Close(); err != nil {
		t.Fatalf("Close hybrid RW: %v", err)
	}
	rw = nil
}
