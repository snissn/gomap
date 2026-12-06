package treedb

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/db"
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
