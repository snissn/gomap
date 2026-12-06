package readonly_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/readonly"
)

type countingReaderAt struct {
	r     *bytes.Reader
	reads atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.reads.Add(1)
	return c.r.ReadAt(p, off)
}

type trackingCloser struct {
	closes atomic.Int64
}

func (c *trackingCloser) Close() error {
	c.closes.Add(1)
	return nil
}

func TestOpen_LocalAndRemoteParity(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.ValueLog.PointerThreshold = 64

	wdb, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}

	expected := make(map[string][]byte)
	prefixes := []string{"alpha/", "beta/", "gamma/"}
	for pIdx, prefix := range prefixes {
		for i := 0; i < 200; i++ {
			k := fmt.Sprintf("%s%04d", prefix, i)
			var v []byte
			switch i % 4 {
			case 0:
				// Inline value (< 64 bytes).
				v = []byte(fmt.Sprintf("inline-%d-%d", pIdx, i))
			case 1:
				// Large compressible value (>= 64 bytes -> value_vlog).
				v = bytes.Repeat([]byte(fmt.Sprintf("compressible-%s-%04d|", prefix, i)), 20)
			case 2:
				// Large pseudo-random-ish value (>= 64 bytes -> value_vlog).
				v = make([]byte, 512)
				for j := range v {
					v[j] = byte((i*31 + j*17 + pIdx*7) & 0xff)
				}
			case 3:
				// Empty value.
				v = []byte{}
			}
			if err := wdb.Set([]byte(k), v); err != nil {
				t.Fatalf("Set(%q): %v", k, err)
			}
			expected[k] = v
		}
	}

	// Delete a few keys to verify tombstones are not surfaced.
	deletedKeys := []string{"alpha/0005", "beta/0042", "gamma/0199"}
	for _, dk := range deletedKeys {
		if err := wdb.Delete([]byte(dk)); err != nil {
			t.Fatalf("Delete(%q): %v", dk, err)
		}
		delete(expected, dk)
	}

	if err := wdb.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := wdb.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	sortedKeys := make([]string, 0, len(expected))
	for k := range expected {
		sortedKeys = append(sortedKeys, k)
	}
	sort.Strings(sortedKeys)

	// Verify local read-only open parity (with checksums enabled and disabled).
	for _, verify := range []bool{true, false} {
		t.Run(fmt.Sprintf("local_verify_%v", verify), func(t *testing.T) {
			rdb, err := readonly.Open(readonly.Options{
				Dir:             dir,
				VerifyChecksums: verify,
			})
			if err != nil {
				t.Fatalf("readonly.Open: %v", err)
			}
			assertDBParity(t, rdb, expected, sortedKeys, deletedKeys)

			// Close must be idempotent and reject subsequent operations.
			if err := rdb.Close(); err != nil {
				t.Fatalf("Close #1: %v", err)
			}
			if err := rdb.Close(); err != nil {
				t.Fatalf("Close #2: %v", err)
			}
			if _, err := rdb.Get([]byte("alpha/0000")); !errors.Is(err, readonly.ErrClosed) {
				t.Fatalf("Get after Close: got err=%v, want ErrClosed", err)
			}
			if _, err := rdb.Has([]byte("alpha/0000")); !errors.Is(err, readonly.ErrClosed) {
				t.Fatalf("Has after Close: got err=%v, want ErrClosed", err)
			}
			if _, err := rdb.Iterator(nil, nil); !errors.Is(err, readonly.ErrClosed) {
				t.Fatalf("Iterator after Close: got err=%v, want ErrClosed", err)
			}
		})
	}

	// Now copy ONLY maindb/index.db (ZERO .log files) to a fresh directory and
	// register all value_vlog/*.log and leaf_vlog/*.log as RemoteSegments.
	mainDir := filepath.Join(dir, "maindb")
	srcIdx := filepath.Join(mainDir, "index.db")
	if _, err := os.Stat(srcIdx); err != nil {
		mainDir = dir
		srcIdx = filepath.Join(dir, "index.db")
	}

	remoteRoot := t.TempDir()
	remoteMain := filepath.Join(remoteRoot, "maindb")
	if err := os.MkdirAll(remoteMain, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	idxBytes, err := os.ReadFile(srcIdx)
	if err != nil {
		t.Fatalf("ReadFile(index.db): %v", err)
	}
	if err := os.WriteFile(filepath.Join(remoteMain, "index.db"), idxBytes, 0o600); err != nil {
		t.Fatalf("WriteFile(index.db): %v", err)
	}

	var (
		remoteSegs []readonly.RemoteSegment
		readers    []*countingReaderAt
		closers    []*trackingCloser
		valueSegs  int
		leafSegs   int
	)
	for _, sub := range []string{"value_vlog", "leaf_vlog"} {
		subDir := filepath.Join(mainDir, sub)
		entries, err := os.ReadDir(subDir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			t.Fatalf("ReadDir(%s): %v", subDir, err)
		}
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(subDir, e.Name()))
			if err != nil {
				t.Fatalf("ReadFile(%s/%s): %v", sub, e.Name(), err)
			}
			cr := &countingReaderAt{r: bytes.NewReader(raw)}
			tc := &trackingCloser{}
			readers = append(readers, cr)
			closers = append(closers, tc)
			remoteSegs = append(remoteSegs, readonly.RemoteSegment{
				Path:   filepath.ToSlash(filepath.Join(sub, e.Name())),
				Size:   int64(len(raw)),
				Reader: cr,
				Closer: tc,
			})
			if sub == "value_vlog" {
				valueSegs++
			} else {
				leafSegs++
			}
		}
	}
	if valueSegs == 0 {
		t.Fatalf("expected at least one value_vlog segment to be created")
	}
	t.Logf("registered %d remote value_vlog segments and %d remote leaf_vlog segments", valueSegs, leafSegs)

	rdb, err := readonly.Open(readonly.Options{
		Dir:             remoteRoot,
		RemoteSegments:  remoteSegs,
		VerifyChecksums: true,
	})
	if err != nil {
		t.Fatalf("readonly.Open(remote): %v", err)
	}

	assertDBParity(t, rdb, expected, sortedKeys, deletedKeys)

	var totalRemoteReads int64
	for _, cr := range readers {
		totalRemoteReads += cr.reads.Load()
	}
	if totalRemoteReads == 0 {
		t.Fatalf("expected non-zero remote ReadAt calls, got 0")
	}

	if err := rdb.Close(); err != nil {
		t.Fatalf("remote Close #1: %v", err)
	}
	if err := rdb.Close(); err != nil {
		t.Fatalf("remote Close #2: %v", err)
	}
	for i, tc := range closers {
		if got := tc.closes.Load(); got != 1 {
			t.Fatalf("remote segment %d closer called %d times, want 1", i, got)
		}
	}
}

func assertDBParity(t *testing.T, db *readonly.DB, expected map[string][]byte, sortedKeys []string, deletedKeys []string) {
	t.Helper()

	// Point Get and Has on all live keys.
	for _, k := range sortedKeys {
		want := expected[k]
		got, err := db.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q): len=%d want len=%d", k, len(got), len(want))
		}
		ok, err := db.Has([]byte(k))
		if err != nil {
			t.Fatalf("Has(%q): %v", k, err)
		}
		if !ok {
			t.Fatalf("Has(%q) = false, want true", k)
		}
	}

	// Point Get and Has on missing and deleted keys.
	misses := append([]string{"", "0000", "alpha/9999", "zzz/missing"}, deletedKeys...)
	for _, k := range misses {
		got, err := db.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(miss %q): %v", k, err)
		}
		if got != nil {
			t.Fatalf("Get(miss %q) = %q, want nil", k, got)
		}
		ok, err := db.Has([]byte(k))
		if err != nil {
			t.Fatalf("Has(miss %q): %v", k, err)
		}
		if ok {
			t.Fatalf("Has(miss %q) = true, want false", k)
		}
	}

	// Full forward scan.
	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator(nil, nil): %v", err)
	}
	var gotKeys []string
	for ; it.Valid(); it.Next() {
		k := string(it.KeyCopy(nil))
		v := it.ValueCopy(nil)
		want, ok := expected[k]
		if !ok {
			t.Fatalf("Iterator yielded unexpected key %q", k)
		}
		if !bytes.Equal(v, want) {
			t.Fatalf("Iterator(%q) value mismatch: got len=%d want len=%d", k, len(v), len(want))
		}
		gotKeys = append(gotKeys, k)
	}
	if err := it.Error(); err != nil {
		t.Fatalf("Iterator error: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("Iterator close: %v", err)
	}
	if len(gotKeys) != len(sortedKeys) {
		t.Fatalf("forward scan count=%d want=%d", len(gotKeys), len(sortedKeys))
	}
	for i := range sortedKeys {
		if gotKeys[i] != sortedKeys[i] {
			t.Fatalf("forward scan[%d] = %q, want %q", i, gotKeys[i], sortedKeys[i])
		}
	}

	// Prefix forward scan [beta/, beta0).
	pit, err := db.Iterator([]byte("beta/"), []byte("beta0"))
	if err != nil {
		t.Fatalf("Iterator(beta): %v", err)
	}
	var wantBeta []string
	for _, k := range sortedKeys {
		if strings.HasPrefix(k, "beta/") {
			wantBeta = append(wantBeta, k)
		}
	}
	var gotBeta []string
	for ; pit.Valid(); pit.Next() {
		gotBeta = append(gotBeta, string(pit.Key()))
	}
	if err := pit.Error(); err != nil {
		t.Fatalf("prefix Iterator error: %v", err)
	}
	if err := pit.Close(); err != nil {
		t.Fatalf("prefix Iterator close: %v", err)
	}
	if len(gotBeta) != len(wantBeta) {
		t.Fatalf("prefix scan count=%d want=%d", len(gotBeta), len(wantBeta))
	}
	for i := range wantBeta {
		if gotBeta[i] != wantBeta[i] {
			t.Fatalf("prefix scan[%d] = %q, want %q", i, gotBeta[i], wantBeta[i])
		}
	}

	// Full reverse scan.
	rit, err := db.ReverseIterator(nil, nil)
	if err != nil {
		t.Fatalf("ReverseIterator(nil, nil): %v", err)
	}
	var gotRev []string
	for ; rit.Valid(); rit.Next() {
		k := string(rit.KeyCopy(nil))
		v := rit.ValueCopy(nil)
		want, ok := expected[k]
		if !ok {
			t.Fatalf("ReverseIterator yielded unexpected key %q", k)
		}
		if !bytes.Equal(v, want) {
			t.Fatalf("ReverseIterator(%q) value mismatch", k)
		}
		gotRev = append(gotRev, k)
	}
	if err := rit.Error(); err != nil {
		t.Fatalf("ReverseIterator error: %v", err)
	}
	if err := rit.Close(); err != nil {
		t.Fatalf("ReverseIterator close: %v", err)
	}
	if len(gotRev) != len(sortedKeys) {
		t.Fatalf("reverse scan count=%d want=%d", len(gotRev), len(sortedKeys))
	}
	for i := range sortedKeys {
		want := sortedKeys[len(sortedKeys)-1-i]
		if gotRev[i] != want {
			t.Fatalf("reverse scan[%d] = %q, want %q", i, gotRev[i], want)
		}
	}

	// Prefix reverse scan [beta/, beta0).
	rpit, err := db.ReverseIterator([]byte("beta/"), []byte("beta0"))
	if err != nil {
		t.Fatalf("ReverseIterator(beta): %v", err)
	}
	var gotRevBeta []string
	for ; rpit.Valid(); rpit.Next() {
		gotRevBeta = append(gotRevBeta, string(rpit.Key()))
	}
	if err := rpit.Error(); err != nil {
		t.Fatalf("prefix ReverseIterator error: %v", err)
	}
	if err := rpit.Close(); err != nil {
		t.Fatalf("prefix ReverseIterator close: %v", err)
	}
	if len(gotRevBeta) != len(wantBeta) {
		t.Fatalf("prefix reverse scan count=%d want=%d", len(gotRevBeta), len(wantBeta))
	}
	for i := range wantBeta {
		want := wantBeta[len(wantBeta)-1-i]
		if gotRevBeta[i] != want {
			t.Fatalf("prefix reverse scan[%d] = %q, want %q", i, gotRevBeta[i], want)
		}
	}
}

func TestOpen_DependencyBoundary(t *testing.T) {
	forbidden := []string{
		"github.com/snissn/gomap/TreeDB/db",
		"github.com/snissn/gomap/TreeDB/caching",
		"github.com/snissn/gomap/TreeDB/zipper",
		"github.com/snissn/gomap/TreeDB/freelist",
		"github.com/snissn/gomap/TreeDB/template",
		"github.com/snissn/gomap/TreeDB/internal/rootpublication",
		"github.com/snissn/gomap/TreeDB/internal/commitlog",
		"github.com/snissn/gomap/TreeDB/internal/memtable",
		"github.com/snissn/gomap/TreeDB/internal/skiplist",
		"github.com/snissn/gomap/TreeDB/internal/dictdb",
		"github.com/snissn/gomap/TreeDB/internal/templatedb",
		"net/http",
	}

	targets := []struct {
		name string
		env  []string
	}{
		{name: "native"},
		{name: "js_wasm", env: []string{"GOOS=js", "GOARCH=wasm"}},
	}

	for _, tc := range targets {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command("go", "list", "-deps", ".")
			cmd.Env = append(os.Environ(), tc.env...)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("go list -deps (%s): %v\n%s", tc.name, err, out)
			}
			deps := make(map[string]struct{})
			for _, line := range strings.Split(string(out), "\n") {
				line = strings.TrimSpace(line)
				if line != "" {
					deps[line] = struct{}{}
				}
			}
			if _, ok := deps["github.com/snissn/gomap/TreeDB"]; ok {
				t.Fatalf("%s: TreeDB/readonly must not depend on root github.com/snissn/gomap/TreeDB", tc.name)
			}
			for _, bad := range forbidden {
				if _, ok := deps[bad]; ok {
					t.Errorf("%s: TreeDB/readonly transitively imports forbidden package %q", tc.name, bad)
				}
			}
		})
	}
}

var _ io.ReaderAt = (*countingReaderAt)(nil)

func TestOpen_SharedLockRejectsActiveWriter(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.ValueLog.PointerThreshold = 64

	wdb, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	if err := wdb.Set([]byte("k1"), []byte("v1")); err != nil {
		_ = wdb.Close()
		t.Fatalf("Set: %v", err)
	}
	if err := wdb.Checkpoint(); err != nil {
		_ = wdb.Close()
		t.Fatalf("Checkpoint: %v", err)
	}

	// While the writer holds LOCK, readonly.Open must fail.
	if ro, err := readonly.Open(readonly.Options{Dir: dir}); err == nil {
		_ = ro.Close()
		_ = wdb.Close()
		t.Fatalf("readonly.Open unexpectedly succeeded while writer held LOCK")
	}
	if err := wdb.Close(); err != nil {
		t.Fatalf("writer Close: %v", err)
	}

	// Once the writer closes, readonly.Open acquires the shared lock and blocks a writer.
	ro1, err := readonly.Open(readonly.Options{Dir: dir})
	if err != nil {
		t.Fatalf("readonly.Open(1): %v", err)
	}

	// A writer must be blocked while the shared reader holds LOCK.
	if wdb2, err := treedb.Open(opts); err == nil {
		_ = wdb2.Close()
		_ = ro1.Close()
		t.Fatalf("writer Open unexpectedly succeeded while shared readonly handle was open")
	}

	if err := ro1.Close(); err != nil {
		t.Fatalf("ro1.Close: %v", err)
	}

	// Once the reader closes, a writer can re-open cleanly.
	wdb3, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("writer re-Open after readers closed: %v", err)
	}
	if err := wdb3.Close(); err != nil {
		t.Fatalf("wdb3.Close: %v", err)
	}
}

func TestOpen_RejectsUnrecoveredWAL(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.ValueLog.PointerThreshold = 64

	wdb, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	if err := wdb.Set([]byte("k1"), []byte("v1")); err != nil {
		_ = wdb.Close()
		t.Fatalf("Set: %v", err)
	}
	if err := wdb.Checkpoint(); err != nil {
		_ = wdb.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := wdb.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate an unapplied WAL segment left after a crash next to index.db.
	baseDir := dir
	if _, err := os.Stat(filepath.Join(dir, "maindb", "index.db")); err == nil {
		baseDir = filepath.Join(dir, "maindb")
	}
	walDir := filepath.Join(baseDir, "wal")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(wal): %v", err)
	}
	walSeg := filepath.Join(walDir, "commit-l0-000001.log")
	if err := os.WriteFile(walSeg, []byte("unapplied-wal-bytes"), 0o644); err != nil {
		t.Fatalf("WriteFile(wal): %v", err)
	}

	ro, err := readonly.Open(readonly.Options{Dir: dir})
	if err == nil {
		_ = ro.Close()
		t.Fatalf("readonly.Open succeeded with non-empty WAL segment, want ErrRecoveryRequired")
	}
	if !errors.Is(err, readonly.ErrRecoveryRequired) {
		t.Fatalf("readonly.Open error = %v, want ErrRecoveryRequired", err)
	}
}

func TestGet_RejectsUnsupportedTemplatePayload(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.ValueLog.PointerThreshold = 1

	wdb, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	// Construct a value-log payload carrying the TreeDB template header magic ('T','M',1,1).
	tmplVal := append([]byte{'T', 'M', 1, 1, 0x01}, bytes.Repeat([]byte("x"), 64)...)
	if err := wdb.Set([]byte("tmpl-key"), tmplVal); err != nil {
		_ = wdb.Close()
		t.Fatalf("Set(tmpl-key): %v", err)
	}
	if err := wdb.Checkpoint(); err != nil {
		_ = wdb.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := wdb.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	ro, err := readonly.Open(readonly.Options{Dir: dir})
	if err != nil {
		t.Fatalf("readonly.Open: %v", err)
	}
	defer func() { _ = ro.Close() }()

	_, err = ro.Get([]byte("tmpl-key"))
	if !errors.Is(err, readonly.ErrUnsupportedTemplatePayload) {
		t.Fatalf("Get(tmpl-key) error = %v, want ErrUnsupportedTemplatePayload", err)
	}
}

func TestOpen_RejectsMissingValueLogDependency(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.ValueLog.PointerThreshold = 1

	wdb, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	// Checkpoint 1 (fills meta slot 1 with a value-log dependency).
	if err := wdb.Set([]byte("k1"), bytes.Repeat([]byte("v"), 512)); err != nil {
		_ = wdb.Close()
		t.Fatalf("Set(k1): %v", err)
	}
	if err := wdb.Checkpoint(); err != nil {
		_ = wdb.Close()
		t.Fatalf("Checkpoint(1): %v", err)
	}
	// Checkpoint 2 (fills meta slot 0 with the same value-log dependency, so both slots depend on it).
	if err := wdb.Set([]byte("k2"), bytes.Repeat([]byte("w"), 512)); err != nil {
		_ = wdb.Close()
		t.Fatalf("Set(k2): %v", err)
	}
	if err := wdb.Checkpoint(); err != nil {
		_ = wdb.Close()
		t.Fatalf("Checkpoint(2): %v", err)
	}
	if err := wdb.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Remove all value_vlog segments so both durable root slots have broken closures.
	baseDir := dir
	if _, err := os.Stat(filepath.Join(dir, "maindb", "index.db")); err == nil {
		baseDir = filepath.Join(dir, "maindb")
	}
	vlogDir := filepath.Join(baseDir, "value_vlog")
	entries, err := os.ReadDir(vlogDir)
	if err != nil || len(entries) == 0 {
		t.Fatalf("expected value_vlog segments in %s, err=%v", vlogDir, err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".log") {
			if err := os.Remove(filepath.Join(vlogDir, e.Name())); err != nil {
				t.Fatalf("Remove(%s): %v", e.Name(), err)
			}
		}
	}

	ro, err := readonly.Open(readonly.Options{Dir: dir})
	if err == nil {
		_ = ro.Close()
		t.Fatalf("readonly.Open succeeded despite missing value-log dependency on both slots")
	}
	if !errors.Is(err, readonly.ErrNoValidMeta) {
		t.Fatalf("readonly.Open error = %v, want ErrNoValidMeta", err)
	}
}

func TestOpen_ZSTDByteSplit4Values(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
	opts.ValueLog.BlockCodec = treedb.ValueLogBlockZSTD

	wdb, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}

	expected := make(map[string][]byte, 16)
	for i := 0; i < 8; i++ {
		// Float32 embedding vector (1024 bytes -> triggers BlockCodecZSTDByteSplit4 rot1).
		v := make([]byte, 256*4)
		for j := 0; j < 256; j++ {
			f := float32(i+1)*0.01 + float32(j)*0.001
			binary.LittleEndian.PutUint32(v[j*4:], math.Float32bits(f))
		}
		k := fmt.Sprintf("emb/%04d", i)
		if err := wdb.Set([]byte(k), v); err != nil {
			_ = wdb.Close()
			t.Fatalf("Set(%q): %v", k, err)
		}
		expected[k] = v
	}
	for i := 0; i < 8; i++ {
		// Structured uint32 array (1024 bytes -> triggers BlockCodecZSTDByteSplit4 MSB).
		v := make([]byte, 256*4)
		for j := 0; j < 256; j++ {
			binary.LittleEndian.PutUint32(v[j*4:], uint32(i*1000+j))
		}
		k := fmt.Sprintf("u32/%04d", i)
		if err := wdb.Set([]byte(k), v); err != nil {
			_ = wdb.Close()
			t.Fatalf("Set(%q): %v", k, err)
		}
		expected[k] = v
	}

	if err := wdb.Checkpoint(); err != nil {
		_ = wdb.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := wdb.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rdb, err := readonly.Open(readonly.Options{
		Dir:             dir,
		VerifyChecksums: true,
	})
	if err != nil {
		t.Fatalf("readonly.Open: %v", err)
	}
	defer func() { _ = rdb.Close() }()

	for k, want := range expected {
		got, err := rdb.Get([]byte(k))
		if err != nil {
			t.Fatalf("readonly.Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("readonly.Get(%q) mismatch: got %d bytes, want %d bytes", k, len(got), len(want))
		}
	}
}
