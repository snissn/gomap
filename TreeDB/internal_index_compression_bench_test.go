package treedb_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

type indexStats struct {
	indexBytes       int64
	indexGzipBytes   int64
	gzipRatio        float64
	leafVlogBytes    int64
	internalPages    int
	leafLogIntPages  int
	upperIntPages    int
	totalChildren    int64
	leafLogChildren  int64
	upperChildren    int64
	avgFanout        float64
	avgLeafLogFanout float64
	avgUpperFanout   float64
	treeHeight       int
	pageFlagCounts   map[uint16]int
}

func inspectIndexDB(t testing.TB, dir string) indexStats {
	t.Helper()
	return inspectIndexDBFromRoot(t, dir, 0)
}

func inspectIndexDBFromRoot(t testing.TB, dir string, userRoot uint64) indexStats {
	t.Helper()
	var st indexStats
	st.pageFlagCounts = make(map[uint16]int)

	baseDir := filepath.Join(dir, "maindb")
	if _, err := os.Stat(filepath.Join(baseDir, "index.db")); err != nil {
		baseDir = dir
	}
	indexPath := filepath.Join(baseDir, "index.db")
	data, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatalf("read index.db: %v", err)
	}
	st.indexBytes = int64(len(data))

	var gzBuf bytes.Buffer
	gw, err := gzip.NewWriterLevel(&gzBuf, 6)
	if err != nil {
		t.Fatalf("gzip writer: %v", err)
	}
	if _, err := gw.Write(data); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	st.indexGzipBytes = int64(gzBuf.Len())
	if st.indexGzipBytes > 0 {
		st.gzipRatio = float64(st.indexBytes) / float64(st.indexGzipBytes)
	}

	leafVlogDir := filepath.Join(baseDir, "leaf_vlog")
	if entries, err := os.ReadDir(leafVlogDir); err == nil {
		for _, e := range entries {
			if info, err := e.Info(); err == nil && !info.IsDir() {
				st.leafVlogBytes += info.Size()
			}
		}
	}

	numPages := len(data) / page.PageSize
	if numPages < 2 {
		return st
	}

	// The whole-file comparison reports every internal page. If a user root
	// was supplied, follow only that tree, not the separate system tree.
	internalSet := make(map[uint64]bool)
	referenced := make(map[uint64]bool)
	childrenOf := make(map[uint64][]uint64)
	pageIDs := []uint64{userRoot}
	visited := make(map[uint64]bool)
	for i := 0; ; i++ {
		pid := uint64(i + 2)
		if userRoot == 0 {
			if pid >= uint64(numPages) {
				break
			}
		} else {
			if i == len(pageIDs) {
				break
			}
			pid = pageIDs[i]
			if pid < 2 || pid >= uint64(numPages) || visited[pid] {
				t.Fatalf("invalid or repeated user-tree page %d", pid)
			}
			visited[pid] = true
		}
		p := data[pid*page.PageSize : (pid+1)*page.PageSize]
		hdr := page.DecodeHeader(p)
		if hdr.Flags == 0 && userRoot == 0 {
			continue
		}
		n := node.NewNode(p)
		if userRoot != 0 {
			if hdr.PageID != pid || (n.Type() != page.PageTypeInternal && n.Type() != page.PageTypeLeaf) {
				t.Fatalf("invalid user-tree page %d: header=%+v", pid, hdr)
			}
			if n.Type() == page.PageTypeInternal && n.Count() == 0 {
				t.Fatalf("empty internal page %d in user tree", pid)
			}
		}
		if n.Type() == page.PageTypeInternal && n.Count() > 0 {
			internalSet[pid] = true
			st.pageFlagCounts[hdr.Flags]++
			st.internalPages++
			cnt := int(n.Count())
			st.totalChildren += int64(cnt)
			if n.InternalLeafLogRefsEnabled() {
				st.leafLogIntPages++
				st.leafLogChildren += int64(cnt)
			} else {
				st.upperIntPages++
				st.upperChildren += int64(cnt)
				var kids []uint64
				if err := n.WalkInternalChildren(&kids, nil); err == nil {
					childrenOf[pid] = kids
					for _, cid := range kids {
						referenced[cid] = true
					}
					if userRoot != 0 {
						pageIDs = append(pageIDs, kids...)
					}
				} else if userRoot != 0 {
					t.Fatalf("read children of user-tree page %d: %v", pid, err)
				}
			}
		}
	}

	// Compute max height from unreferenced internal root(s) down to leaf_vlog leaves (+1 for leaf level).
	memo := make(map[uint64]int)
	var depthOf func(uint64) int
	depthOf = func(pid uint64) int {
		if d, ok := memo[pid]; ok {
			return d
		}
		kids := childrenOf[pid]
		if len(kids) == 0 {
			memo[pid] = 2 // this internal page + leaf_vlog leaf
			return 2
		}
		best := 1
		for _, cid := range kids {
			if internalSet[cid] {
				if d := depthOf(cid) + 1; d > best {
					best = d
				}
			}
		}
		memo[pid] = best
		return best
	}
	for pid := range internalSet {
		if !referenced[pid] {
			if h := depthOf(pid); h > st.treeHeight {
				st.treeHeight = h
			}
		}
	}

	if st.internalPages > 0 {
		st.avgFanout = float64(st.totalChildren) / float64(st.internalPages)
	}
	if st.leafLogIntPages > 0 {
		st.avgLeafLogFanout = float64(st.leafLogChildren) / float64(st.leafLogIntPages)
	}
	if st.upperIntPages > 0 {
		st.avgUpperFanout = float64(st.upperChildren) / float64(st.upperIntPages)
	}
	return st
}

var reactLikePrefixes = []string{
	"compiler/packages/babel-plugin-react-compiler/src/Validation/ValidateNoDerivedComputationsInEffects.ts",
	"compiler/packages/babel-plugin-react-compiler/src/Validation/ValidateNoCapitalizedCalls.ts",
	"compiler/packages/babel-plugin-react-compiler/src/Validation/ValidatePreservedManualMemoization.ts",
	"compiler/packages/babel-plugin-react-compiler/src/HIR/BuildHIR.ts",
	"compiler/packages/babel-plugin-react-compiler/src/HIR/ComputeUnconditionalBlocks.ts",
	"compiler/packages/babel-plugin-react-compiler/src/Inference/InferReactivePlaces.ts",
	"compiler/packages/babel-plugin-react-compiler/src/Inference/InferMutationAliasingEffects.ts",
	"compiler/packages/babel-plugin-react-compiler/src/ReactiveScopes/BuildReactiveFunction.ts",
	"compiler/packages/babel-plugin-react-compiler/src/ReactiveScopes/MergeReactiveScopesThatInvalidateTogether.ts",
	"compiler/packages/babel-plugin-react-compiler/src/ReactiveScopes/PropagateScopeDependenciesHIR.ts",
	"compiler/packages/babel-plugin-react-compiler/src/Optimization/ConstantPropagation.ts",
	"compiler/packages/babel-plugin-react-compiler/src/Optimization/DeadCodeElimination.ts",
	"compiler/packages/babel-plugin-react-compiler/src/SSA/EnterSSA.ts",
	"compiler/packages/babel-plugin-react-compiler/src/SSA/EliminateRedundantPhi.ts",
	"packages/react-reconciler/src/ReactFiberWorkLoop.js",
	"packages/react-reconciler/src/ReactFiberBeginWork.js",
	"packages/react-reconciler/src/ReactFiberCompleteWork.js",
	"packages/react-reconciler/src/ReactFiberCommitWork.js",
	"packages/react-reconciler/src/ReactFiberHooks.js",
	"packages/react-reconciler/src/ReactFiberLane.js",
	"packages/react-reconciler/src/ReactChildFiber.js",
	"packages/react-dom-bindings/src/client/ReactDOMComponent.js",
	"packages/react-dom-bindings/src/events/DOMPluginEventSystem.js",
	"packages/react-server/src/ReactFlightServer.js",
	"packages/react-server/src/ReactFizzServer.js",
	"packages/react-client/src/ReactFlightClient.js",
	"packages/react-devtools-shared/src/backend/renderer.js",
	"packages/react-devtools-shared/src/devtools/store.js",
	"packages/scheduler/src/forks/Scheduler.js",
	"packages/react/src/ReactHooks.js",
}

func generateReactLikeKeys(n int) [][]byte {
	keys := make([][]byte, 0, n)
	perFile := (n + len(reactLikePrefixes) - 1) / len(reactLikePrefixes)
	namespaces := []string{"e", "s", "r"}
	for fi, pfx := range reactLikePrefixes {
		for j := 0; j < perFile && len(keys) < n; j++ {
			ns := namespaces[j%len(namespaces)]
			symGroup := j / 25
			symIdx := j % 25
			targetFile := reactLikePrefixes[(fi+symIdx)%len(reactLikePrefixes)]
			k := fmt.Sprintf("%s\x00%s::validateEffectComputationBlock_%04d\x00%s::helper_%02d\x00%06d",
				ns, pfx, symGroup, targetFile, symIdx, j)
			keys = append(keys, []byte(k))
		}
	}
	return keys
}

func generateShortRandomKeys(n int, seed int64) [][]byte {
	rng := rand.New(rand.NewSource(seed))
	keys := make([][]byte, n)
	for i := 0; i < n; i++ {
		k := make([]byte, 24)
		binary.BigEndian.PutUint64(k[0:8], rng.Uint64())
		binary.BigEndian.PutUint64(k[8:16], rng.Uint64())
		binary.BigEndian.PutUint64(k[16:24], uint64(i))
		keys[i] = k
	}
	return keys
}

type approachConfig struct {
	name      string
	shortSep  bool
	prefix    bool
	compactCR bool
}

// openIndexCompressionFixture returns the DB and the operation that compacts its
// checkpointed index before the caller inspects persisted pages or reopens it.
func openIndexCompressionFixture(t *testing.T, opts treedb.Options) (*treedb.DB, func()) {
	t.Helper()
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			if err := db.Close(); err != nil {
				t.Errorf("close index compression fixture: %v", err)
			}
		}
	})
	return db, func() {
		t.Helper()
		if runtime.GOOS != "windows" {
			if err := db.VacuumIndexOnline(context.Background()); err != nil {
				t.Fatalf("vacuum index online: %v", err)
			}
		}
		closed = true
		if err := db.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		if runtime.GOOS == "windows" {
			// Index vacuum is supported only offline on Windows. Compare a
			// rebuilt index here too, not the unvacuumed checkpoint file.
			if err := treedb.VacuumIndexOffline(opts); err != nil {
				t.Fatalf("vacuum index offline: %v", err)
			}
		}
	}
}

func inspectCompactedIndexFixture(t *testing.T, opts treedb.Options) indexStats {
	t.Helper()
	if runtime.GOOS != "windows" {
		return inspectIndexDB(t, opts.Dir)
	}
	// The offline rebuild can retain an uncompressed system-tree root. Read
	// the active user root from a read-only reopen and check every internal
	// page reachable from that root against the fixture's compression policy.
	opts.ReadOnly = true
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen rebuilt index read-only: %v", err)
	}
	root, rootErr := strconv.ParseUint(db.Stats()["treedb.root_page"], 10, 64)
	if err := db.Close(); err != nil {
		t.Fatalf("close read-only index: %v", err)
	}
	if rootErr != nil || root < 2 {
		t.Fatalf("read rebuilt user root %d: %v", root, rootErr)
	}
	t.Logf("offline rebuilt index: inspecting persisted user tree at root page %d", root)
	return inspectIndexDBFromRoot(t, opts.Dir, root)
}

func runInternalIndexWorkload(t *testing.T, workload string, cfg approachConfig, keys [][]byte, valSize int) {
	t.Helper()
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.IndexShortestSeparators = cfg.shortSep
	opts.IndexInternalPrefixCompression = cfg.prefix
	opts.IndexInternalCompactChildRefs = cfg.compactCR
	db, closeAndVacuum := openIndexCompressionFixture(t, opts)

	val := bytes.Repeat([]byte("v"), valSize)
	t0 := time.Now()
	const batchSize = 2000
	for i := 0; i < len(keys); i += batchSize {
		end := i + batchSize
		if end > len(keys) {
			end = len(keys)
		}
		b := db.NewBatch()
		for j := i; j < end; j++ {
			if err := b.Set(keys[j], val); err != nil {
				t.Fatalf("set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("batch write: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("batch close: %v", err)
		}
	}
	writeDur := time.Since(t0)

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	closeAndVacuum()

	st := inspectCompactedIndexFixture(t, opts)
	if st.internalPages == 0 {
		t.Fatalf("[%s | %s] expected internal pages > 0", workload, cfg.name)
	}
	wantPrefix := cfg.prefix
	wantCompact := cfg.prefix && cfg.compactCR
	for flags, cnt := range st.pageFlagCounts {
		gotPrefix := flags&0x8000 != 0
		gotCompact := flags&0x1000 != 0
		if gotPrefix != wantPrefix || gotCompact != wantCompact {
			t.Fatalf("[%s | %s] internal page flags=0x%04x (count=%d): got prefix=%t compact=%t, want prefix=%t compact=%t (all=%x)",
				workload, cfg.name, flags, cnt, gotPrefix, gotCompact, wantPrefix, wantCompact, st.pageFlagCounts)
		}
	}

	db2, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()

	rng := rand.New(rand.NewSource(42))
	const getSamples = 50000
	getIdxs := make([]int, getSamples)
	for i := range getIdxs {
		getIdxs[i] = rng.Intn(len(keys))
	}
	for i := 0; i < 2000; i++ {
		v, err := db2.Get(keys[getIdxs[i]])
		if err != nil || len(v) != valSize {
			t.Fatalf("warmup get %d: err=%v len=%d", i, err, len(v))
		}
	}
	tGet := time.Now()
	for _, idx := range getIdxs {
		v, err := db2.Get(keys[idx])
		if err != nil || len(v) != valSize {
			t.Fatalf("get %d: err=%v len=%d", idx, err, len(v))
		}
	}
	getDur := time.Since(tGet)

	const scanSamples = 2000
	const scanSteps = 32
	scanIdxs := make([]int, scanSamples)
	for i := range scanIdxs {
		scanIdxs[i] = rng.Intn(len(keys))
	}
	tScan := time.Now()
	totalScanned := 0
	for _, idx := range scanIdxs {
		it, err := db2.Iterator(keys[idx], nil)
		if err != nil {
			t.Fatalf("iterator: %v", err)
		}
		for step := 0; step < scanSteps && it.Valid(); step++ {
			_ = it.Key()
			_ = it.Value()
			totalScanned++
			it.Next()
		}
		if err := it.Close(); err != nil {
			t.Fatalf("iter close: %v", err)
		}
	}
	scanDur := time.Since(tScan)

	t.Logf("[%s | %-26s] index=%.2f MB (gz6=%.2f MB, %.2fx) intPages=%d (leafLog=%d upper=%d) fanout=%.1f (ll=%.1f up=%.1f) h=%d | write=%.0f ops/s | Get=%.0f ns/op | Seek+32=%.0f ns/op | flags=%x",
		workload, cfg.name,
		float64(st.indexBytes)/(1024*1024), float64(st.indexGzipBytes)/(1024*1024), st.gzipRatio,
		st.internalPages, st.leafLogIntPages, st.upperIntPages,
		st.avgFanout, st.avgLeafLogFanout, st.avgUpperFanout, st.treeHeight,
		float64(len(keys))/writeDur.Seconds(),
		float64(getDur.Nanoseconds())/float64(getSamples),
		float64(scanDur.Nanoseconds())/float64(scanSamples),
		st.pageFlagCounts)
}

func TestInternalIndexCompressionComparison(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping heavy comparison harness in -short mode")
	}
	approaches := []approachConfig{
		{name: "0_Baseline", shortSep: false, prefix: false, compactCR: false},
		{name: "1_ShortestSepOnly", shortSep: true, prefix: false, compactCR: false},
		{name: "2_InternalPrefixOnly", shortSep: false, prefix: true, compactCR: false},
		{name: "3a_Prefix+CompactChildRefs", shortSep: false, prefix: true, compactCR: true},
		{name: "3b_CombinedAggressive", shortSep: true, prefix: true, compactCR: true},
	}

	reactKeys := generateReactLikeKeys(300000)
	t.Run("ReactLike_HierarchicalKeys", func(t *testing.T) {
		for _, cfg := range approaches {
			runInternalIndexWorkload(t, "ReactLike", cfg, reactKeys, 128)
		}
	})

	shortKeys := generateShortRandomKeys(200000, 12345)
	t.Run("ShortRandomKeys", func(t *testing.T) {
		for _, cfg := range approaches {
			runInternalIndexWorkload(t, "ShortRand", cfg, shortKeys, 128)
		}
	})
}

func TestInternalIndexCompressionDefaultEnabled(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.Options{Dir: dir}
	db, closeAndVacuum := openIndexCompressionFixture(t, opts)
	keys := generateReactLikeKeys(12000)
	val := bytes.Repeat([]byte("v"), 128)
	b := db.NewBatch()
	for _, k := range keys {
		if err := b.Set(k, val); err != nil {
			t.Fatalf("set: %v", err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch close: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	closeAndVacuum()

	st := inspectCompactedIndexFixture(t, opts)
	if st.internalPages == 0 {
		t.Fatalf("expected internal pages > 0")
	}
	// Default profile enables InternalPrefixCompression (0x8000) + CompactChildRefs (0x1000)
	// => 0x9083 for leaf-log internal pages and 0x9003 for upper internal pages.
	for flags, cnt := range st.pageFlagCounts {
		if flags&0x8000 == 0 || flags&0x1000 == 0 {
			t.Fatalf("expected all default internal pages to use prefix+compact compression, saw flags=0x%04x count=%d (all=%x)", flags, cnt, st.pageFlagCounts)
		}
	}
	if st.avgLeafLogFanout < 50 {
		t.Fatalf("expected high leaf-log internal fanout (>=50) on ReactLike keys, got %.1f", st.avgLeafLogFanout)
	}

	// Reopen and verify all keys round-trip
	db2, err := treedb.Open(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	for i := 0; i < len(keys); i += 17 {
		v, err := db2.Get(keys[i])
		if err != nil || !bytes.Equal(v, val) {
			t.Fatalf("Get(%d): err=%v len=%d", i, err, len(v))
		}
	}
}

func TestInternalIndexCompressionProfileOverrides(t *testing.T) {
	keys := generateReactLikeKeys(4000)
	val := bytes.Repeat([]byte("v"), 64)

	cases := []approachConfig{
		{name: "Disabled", shortSep: false, prefix: false, compactCR: false},
		{name: "PrefixOnly", shortSep: false, prefix: true, compactCR: false},
		{name: "PrefixCompact", shortSep: true, prefix: true, compactCR: true},
	}

	for _, cfg := range cases {
		t.Run(cfg.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
			opts.IndexShortestSeparators = cfg.shortSep
			opts.IndexInternalPrefixCompression = cfg.prefix
			opts.IndexInternalCompactChildRefs = cfg.compactCR

			db, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			b := db.NewBatch()
			for _, k := range keys {
				if err := b.Set(k, val); err != nil {
					t.Fatalf("set: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := b.Close(); err != nil {
				t.Fatalf("batch close: %v", err)
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("checkpoint: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}

			st := inspectIndexDB(t, dir)
			if st.internalPages == 0 {
				t.Fatalf("expected internal pages > 0")
			}
			wantPrefix := cfg.prefix
			wantCompact := cfg.prefix && cfg.compactCR
			for flags, cnt := range st.pageFlagCounts {
				gotPrefix := flags&0x8000 != 0
				gotCompact := flags&0x1000 != 0
				if gotPrefix != wantPrefix || gotCompact != wantCompact {
					t.Fatalf("internal page flags=0x%04x (count=%d): got prefix=%t compact=%t, want prefix=%t compact=%t (all=%x)",
						flags, cnt, gotPrefix, gotCompact, wantPrefix, wantCompact, st.pageFlagCounts)
				}
			}
		})
	}
}

func TestInternalIndexCompressionReopenCompactChildRefs(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.IndexShortestSeparators = true
	opts.IndexInternalPrefixCompression = true
	opts.IndexInternalCompactChildRefs = true

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	// Use enough keys with non-trivial values to produce both compact leaf-log
	// internal pages (0x9083) and compact upper internal pages (0x9003).
	keys := generateShortRandomKeys(25000, 99)
	val := bytes.Repeat([]byte("z"), 256)
	const batchSize = 2500
	for i := 0; i < len(keys); i += batchSize {
		end := i + batchSize
		if end > len(keys) {
			end = len(keys)
		}
		b := db.NewBatch()
		for j := i; j < end; j++ {
			if err := b.Set(keys[j], val); err != nil {
				t.Fatalf("set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("batch close: %v", err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	st := inspectIndexDB(t, dir)
	if st.leafLogIntPages == 0 || st.upperIntPages == 0 {
		t.Fatalf("expected both leaf-log and upper internal pages, got leafLog=%d upper=%d (flags=%x)",
			st.leafLogIntPages, st.upperIntPages, st.pageFlagCounts)
	}
	for flags, cnt := range st.pageFlagCounts {
		if flags&0x8000 == 0 || flags&0x1000 == 0 {
			t.Fatalf("expected prefix+compact flags (0x8000|0x1000), saw 0x%04x count=%d (all=%x)", flags, cnt, st.pageFlagCounts)
		}
	}

	db2, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()

	for i, k := range keys {
		got, err := db2.Get(k)
		if err != nil || !bytes.Equal(got, val) {
			t.Fatalf("reopen Get(%d): err=%v len=%d", i, err, len(got))
		}
	}
}
