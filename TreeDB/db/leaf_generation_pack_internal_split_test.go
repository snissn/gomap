package db

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/freelist"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
)

// collectInternalLeafChildren walks an internal B+Tree in p and collects all
// (key, LeafLogPtr) entries at the bottom internal level, verifying checksums
// and sorted separator keys on every internal page.
func collectInternalLeafChildren(t *testing.T, p *pager.Pager, rootID uint64) map[string]page.LeafLogPtr {
	t.Helper()
	got := make(map[string]page.LeafLogPtr)
	var walk func(id uint64)
	walk = func(id uint64) {
		data, err := p.Get(id)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", id, err)
		}
		n := node.NewNodeView(data)
		if !n.VerifyChecksum() {
			t.Fatalf("checksum mismatch on page %d", id)
		}
		if n.Type() != page.PageTypeInternal {
			t.Fatalf("unexpected page type %d on page %d", n.Type(), id)
		}
		var prevKey []byte
		for i := uint16(0); i < n.Count(); i++ {
			k, ref, err := n.GetInternalEntryRefView(i)
			if err != nil {
				t.Fatalf("page %d entry %d: %v", id, i, err)
			}
			kCopy := append([]byte(nil), k...)
			if i > 0 && bytes.Compare(prevKey, kCopy) >= 0 {
				t.Fatalf("page %d unsorted keys at %d: %q >= %q", id, i, prevKey, kCopy)
			}
			prevKey = kCopy
			if ref.Kind == page.ChildRefPage {
				walk(ref.Page)
			} else {
				got[string(kCopy)] = ref.Log
			}
		}
	}
	walk(rootID)
	return got
}

// buildDenseCompactInternalTree creates a 2-level internal tree in p where the
// root internal page is packed nearly full with prefix-compressed compact page
// child refs (consecutive child IDs => 1-byte deltas). Each child internal page
// holds a single leaf-log ref whose FileID alternates between fileA and fileB.
func buildDenseCompactInternalTree(t *testing.T, p *pager.Pager, fileA, fileB uint32) (rootID uint64, childIDs []uint64, wantKeys map[string]page.LeafLogPtr) {
	t.Helper()
	wantKeys = make(map[string]page.LeafLogPtr)

	// Reserve meta pages 0 and 1 so rootID starts at page 2 (rewriteNode treats id==0 as empty).
	if _, err := p.Alloc(2); err != nil {
		t.Fatalf("alloc meta pages: %v", err)
	}
	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("alloc root: %v", err)
	}
	rootBuf := make([]byte, page.PageSize)
	rb := node.NewBuilderWithOptions(rootBuf, page.PageTypeInternal, node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	rb.SetPageID(rootID)

	for i := 0; i < 1200; i++ {
		k := []byte(fmt.Sprintf("k/%04d", i))
		cid := rootID + 1 + uint64(i)
		if err := rb.AddInternalChildRef(k, page.PageChildRef(cid)); err != nil {
			if err == node.ErrNodeFull {
				break
			}
			t.Fatalf("root add %d: %v", i, err)
		}
		allocID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("alloc child %d: %v", i, err)
		}
		if allocID != cid {
			t.Fatalf("expected consecutive child ID %d, got %d", cid, allocID)
		}
		fid := fileA
		if i%2 == 1 {
			fid = fileB
		}
		leafPtr := page.LeafLogPtr{
			FileID:           fid,
			Offset:           uint64(4096 + i*64),
			RecordLengthHint: 64,
		}
		cbuf := make([]byte, page.PageSize)
		cb := node.NewBuilderWithOptions(cbuf, page.PageTypeInternal, node.BuilderOptions{
			InternalPrefixCompression: true,
			InternalCompactChildRefs:  true,
		})
		cb.SetPageID(cid)
		if err := cb.AddInternalChildRef(k, page.LeafLogChildRef(leafPtr)); err != nil {
			t.Fatalf("child %d add: %v", i, err)
		}
		if err := p.Write(cid, cb.Finish().Data()); err != nil {
			t.Fatalf("write child %d: %v", i, err)
		}
		childIDs = append(childIDs, cid)
		wantKeys[string(k)] = leafPtr
	}
	if len(childIDs) < 200 {
		t.Fatalf("expected dense compact root with >=200 children, got %d", len(childIDs))
	}
	if err := p.Write(rootID, rb.Finish().Data()); err != nil {
		t.Fatalf("write root: %v", err)
	}
	return rootID, childIDs, wantKeys
}

func TestLeafGenerationPackRewriteNode_CompactChildRefExpansionSplits(t *testing.T) {
	dir := t.TempDir()
	basePager, err := pager.Open(filepath.Join(dir, "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("open pager: %v", err)
	}
	defer basePager.Close()

	// FileID 1 is rewritten; FileID 2 stays untouched => alternating children
	// get private staging IDs (>= 1<<63) while siblings keep small source IDs,
	// expanding compact child-ref deltas from 1B to 10B.
	const srcFileID = uint32(1)
	const keepFileID = uint32(2)
	const dstFileID = uint32(99)

	rootID, _, wantKeys := buildDenseCompactInternalTree(t, basePager, srcFileID, keepFileID)

	stagingPager, err := pager.NewOverlay(64*1024, leafGenerationPackPrivatePageIDBase, basePager)
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}
	defer stagingPager.Close()

	alloc := &leafGenerationPackStagingAllocator{pager: stagingPager}
	leafRemap := make(map[page.LeafLogPtr]page.ChildRef)
	expectedAfter := make(map[string]page.LeafLogPtr, len(wantKeys))
	for k, ptr := range wantKeys {
		if ptr.FileID == srcFileID {
			remapped := page.LeafLogPtr{
				FileID:           dstFileID,
				Offset:           ptr.Offset + 1024,
				RecordLengthHint: ptr.RecordLengthHint,
			}
			leafRemap[ptr] = page.LeafLogChildRef(remapped)
			expectedAfter[k] = remapped
		} else {
			expectedAfter[k] = ptr
		}
	}

	ctx := &leafRefRewriteCtx{
		pager:       stagingPager,
		alloc:       alloc,
		sourceIDs:   map[uint32]struct{}{srcFileID: {}},
		leafPtrMap:  leafRemap,
		internalMap: make(map[uint64]uint64),
	}

	newRoot, changed, err := ctx.rewriteNode(rootID)
	if err != nil {
		t.Fatalf("rewriteNode failed on compact child-ref expansion: %v", err)
	}
	if !changed || newRoot == rootID {
		t.Fatalf("expected root to change, got changed=%t newRoot=%d rootID=%d", changed, newRoot, rootID)
	}

	// Verify the rewritten staged tree actually split (new root has fewer children than original dense root)
	// and has every key pointing to its expected leaf ref.
	newRootData, err := stagingPager.Get(newRoot)
	if err != nil {
		t.Fatalf("get newRoot: %v", err)
	}
	if n := node.NewNodeView(newRootData); n.Count() >= uint16(len(wantKeys)) {
		t.Fatalf("expected compact child-ref expansion to split root, got count=%d vs original=%d", n.Count(), len(wantKeys))
	}
	gotStaged := collectInternalLeafChildren(t, stagingPager, newRoot)
	if len(gotStaged) != len(expectedAfter) {
		t.Fatalf("staged keys=%d want %d", len(gotStaged), len(expectedAfter))
	}
	for k, want := range expectedAfter {
		if got := gotStaged[k]; got != want {
			t.Fatalf("staged key %q: got %+v, want %+v", k, got, want)
		}
	}

	// Also verify staged publication (cloneLeafGenerationPackStagedNode) works
	// when publishing the split staged tree back to a live pager.
	pubPager, err := pager.Open(filepath.Join(dir, "pub.db"), 64*1024)
	if err != nil {
		t.Fatalf("open pub pager: %v", err)
	}
	defer pubPager.Close()
	for pid := uint64(0); pid < basePager.PageCount(); pid++ {
		data, err := basePager.Get(pid)
		if err != nil {
			t.Fatalf("base get %d: %v", pid, err)
		}
		allocID, err := pubPager.Alloc(1)
		if err != nil {
			t.Fatalf("pub alloc %d: %v", pid, err)
		}
		if allocID != pid {
			t.Fatalf("pub alloc mismatch: %d != %d", allocID, pid)
		}
		if err := pubPager.Write(pid, data); err != nil {
			t.Fatalf("pub write %d: %v", pid, err)
		}
	}
	pubAlloc := &leafGenerationPackPublishAllocator{
		pager:     pubPager,
		allocator: freelist.New(pubPager, 0),
	}
	remap := make(map[uint64]uint64)
	publishedRoot, err := cloneLeafGenerationPackStagedNode(stagingPager, newRoot, pubAlloc, remap)
	if err != nil {
		t.Fatalf("cloneLeafGenerationPackStagedNode failed: %v", err)
	}
	gotPub := collectInternalLeafChildren(t, pubPager, publishedRoot)
	if len(gotPub) != len(expectedAfter) {
		t.Fatalf("published keys=%d want %d", len(gotPub), len(expectedAfter))
	}
	for k, want := range expectedAfter {
		if got := gotPub[k]; got != want {
			t.Fatalf("published key %q: got %+v, want %+v", k, got, want)
		}
	}
}

type alternatingGapAlloc struct {
	low  uint64
	high uint64
	turn int
}

func (a *alternatingGapAlloc) Alloc(_ uint64) (uint64, error) {
	if a.low > a.high {
		return 0, fmt.Errorf("test allocator exhausted")
	}
	var id uint64
	if a.turn%2 == 0 {
		id = a.low
		a.low++
	} else {
		id = a.high
		a.high--
	}
	a.turn++
	return id, nil
}

func TestVacuumOnlineClone_CompactChildRefExpansionSplits(t *testing.T) {
	dir := t.TempDir()
	oldPager, err := pager.Open(filepath.Join(dir, "old.db"), 64*1024)
	if err != nil {
		t.Fatalf("open old pager: %v", err)
	}
	defer oldPager.Close()

	rootID, childIDs, wantKeys := buildDenseCompactInternalTree(t, oldPager, 1, 2)

	newPager, err := pager.Open(filepath.Join(dir, "new.db"), 64*1024)
	if err != nil {
		t.Fatalf("open new pager: %v", err)
	}
	defer newPager.Close()

	// Pre-allocate a pool of pages and alternate low/high IDs so adjacent
	// cloned children have ~2000-page deltas (2-3 bytes each vs 1 byte in source),
	// forcing the cloned dense internal page to overflow and split.
	poolSize := len(childIDs) + 2000
	if _, err := newPager.Alloc(poolSize); err != nil {
		t.Fatalf("prealloc newPager: %v", err)
	}
	wideAlloc := &alternatingGapAlloc{low: 2, high: uint64(poolSize - 1)}
	newRoot, err := vacuumClonePagerTreeWithLeafRefs(oldPager, rootID, wideAlloc, newPager, false)
	if err != nil {
		t.Fatalf("vacuumClonePagerTreeWithLeafRefs failed on compact child-ref expansion: %v", err)
	}

	newRootData, err := newPager.Get(newRoot)
	if err != nil {
		t.Fatalf("get cloned newRoot: %v", err)
	}
	if n := node.NewNodeView(newRootData); n.Count() >= uint16(len(wantKeys)) {
		t.Fatalf("expected vacuum clone child-ref expansion to split root, got count=%d vs original=%d", n.Count(), len(wantKeys))
	}
	got := collectInternalLeafChildren(t, newPager, newRoot)
	if len(got) != len(wantKeys) {
		t.Fatalf("cloned keys=%d want %d", len(got), len(wantKeys))
	}
	for k, want := range wantKeys {
		if g := got[k]; g != want {
			t.Fatalf("cloned key %q: got %+v, want %+v", k, g, want)
		}
	}
}
