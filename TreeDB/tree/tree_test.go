package tree

import (
	"bytes"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
)

func newTreeWithLeafLogRoot(t *testing.T, sr ValueLogReader, key []byte, ptr page.LeafLogPtr) (*Tree, func()) {
	t.Helper()
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatalf("open pager: %v", err)
	}
	rootID, err := p.Alloc(1)
	if err != nil {
		_ = p.Close()
		t.Fatalf("alloc root: %v", err)
	}
	data, err := p.GetForWrite(rootID)
	if err != nil {
		_ = p.Close()
		t.Fatalf("get root: %v", err)
	}
	b := node.NewBuilder(data, page.PageTypeInternal)
	b.SetPageID(rootID)
	if key == nil {
		key = []byte{}
	}
	if err := b.AddInternalChildRef(key, page.LeafLogChildRef(ptr)); err != nil {
		_ = p.Close()
		t.Fatalf("AddInternalChildRef: %v", err)
	}
	b.FinishNoNode()
	closeFn := func() { _ = p.Close() }
	t.Cleanup(closeFn)
	return New(p, sr, rootID), closeFn
}

type trackedValueReader struct {
	*mapValueReader
	readUnsafeCalls       int
	readUnsafeAppendCalls int
}

type trackedValueReaderWithChecksumMode struct {
	*trackedValueReader
	readChecksumEnabled bool
}

type trackedLeafLogPageReader struct {
	*trackedValueReader
	leafLogPageCalls int
}

func (r *trackedValueReaderWithChecksumMode) ReadChecksumEnabled() bool {
	return r.readChecksumEnabled
}

func (r *trackedValueReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	r.readUnsafeCalls++
	return r.mapValueReader.ReadUnsafe(ptr)
}

func (r *trackedValueReader) ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	r.readUnsafeAppendCalls++
	return r.mapValueReader.ReadUnsafeAppend(ptr, dst)
}

func (r *trackedLeafLogPageReader) ReadLeafLogPageUnsafeTo(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, error) {
	r.leafLogPageCalls++
	val, err := r.mapValueReader.ReadUnsafe(ptr.ValuePtr())
	if err != nil {
		return nil, false, err
	}
	if cap(dst) >= len(val) {
		out := dst[:len(val)]
		copy(out, val)
		return out, true, nil
	}
	return val, false, nil
}

type statefulLeafLogPageReader struct {
	*mapValueReader
	state    LeafLogPageReadState
	reads    int
	views    int
	releases int
	marks    int
}

type statefulLeafLogPageViewLease struct {
	reader *statefulLeafLogPageReader
}

func (l *statefulLeafLogPageViewLease) ReleaseLeafLogPageView() {
	if l != nil && l.reader != nil {
		l.reader.releases++
	}
}

func (l *statefulLeafLogPageViewLease) MarkLeafLogPageViewChecksumVerified() {
	if l != nil && l.reader != nil {
		l.reader.MarkLeafLogPageChecksumVerified(page.LeafLogPtr{})
	}
}

func (r *statefulLeafLogPageReader) ReadChecksumEnabled() bool { return true }

func (r *statefulLeafLogPageReader) ReadLeafLogPageUnsafeToWithState(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, LeafLogPageReadState, error) {
	r.reads++
	val, err := r.mapValueReader.ReadUnsafe(ptr.ValuePtr())
	if err != nil {
		return nil, false, LeafLogPageReadState{}, err
	}
	if cap(dst) >= len(val) {
		out := dst[:len(val)]
		copy(out, val)
		return out, true, r.state, nil
	}
	return val, false, r.state, nil
}

func (r *statefulLeafLogPageReader) ReadLeafLogPageUnsafeViewWithState(ptr page.LeafLogPtr) ([]byte, LeafLogPageViewLease, bool, LeafLogPageReadState, error) {
	r.views++
	val, err := r.mapValueReader.ReadUnsafe(ptr.ValuePtr())
	if err != nil {
		return nil, nil, false, LeafLogPageReadState{}, err
	}
	return val, &statefulLeafLogPageViewLease{reader: r}, true, r.state, nil
}

func (r *statefulLeafLogPageReader) MarkLeafLogPageChecksumVerified(ptr page.LeafLogPtr) {
	r.marks++
	r.state.PageChecksumVerified = true
}

func TestTreeLeafLogVerifiedCacheStateSkipsChecksum(t *testing.T) {
	before := OuterLeafReadStatsSnapshot()
	reader := &statefulLeafLogPageReader{mapValueReader: newMapValueReader(), state: LeafLogPageReadState{RecordChecksumVerified: true, CacheEntryPresent: true}}
	leafData := make([]byte, page.PageSize)
	leaf := node.NewNode(leafData)
	leaf.SetType(page.PageTypeLeaf)
	leaf.SetPageID(1)
	if err := leaf.AddLeafEntry([]byte("k"), []byte("value"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatalf("AddLeafEntry: %v", err)
	}
	leaf.UpdateChecksum()

	ptr := page.LeafLogPtr{FileID: 1, Offset: 8, RecordLengthHint: page.PageSize}
	reader.values[ptr.ValuePtr()] = leafData
	tr, _ := newTreeWithLeafLogRoot(t, reader, []byte{}, ptr)

	got, err := tr.GetAppend([]byte("k"), nil)
	if err != nil {
		t.Fatalf("first GetAppend: %v", err)
	}
	if string(got) != "value" {
		t.Fatalf("first GetAppend=%q", got)
	}
	afterFirst := OuterLeafReadStatsSnapshot()
	if afterFirst.ChecksumVerifiedTotal-before.ChecksumVerifiedTotal != 1 {
		t.Fatalf("checksum verifications delta=%d want 1", afterFirst.ChecksumVerifiedTotal-before.ChecksumVerifiedTotal)
	}
	if afterFirst.ChecksumSkippedTotal != before.ChecksumSkippedTotal {
		t.Fatalf("unexpected checksum skip before verified cache hit")
	}
	if reader.views != 1 || reader.releases != 1 {
		t.Fatalf("view path calls/releases=%d/%d, want 1/1", reader.views, reader.releases)
	}
	if reader.reads != 0 {
		t.Fatalf("fallback leaf-log reads=%d, want view-state path", reader.reads)
	}
	if reader.marks != 1 || !reader.state.PageChecksumVerified {
		t.Fatalf("marks=%d state=%+v, want one verified mark", reader.marks, reader.state)
	}

	got, err = tr.GetAppend([]byte("k"), nil)
	if err != nil {
		t.Fatalf("second GetAppend: %v", err)
	}
	if string(got) != "value" {
		t.Fatalf("second GetAppend=%q", got)
	}
	afterSecond := OuterLeafReadStatsSnapshot()
	if afterSecond.ChecksumVerifiedTotal != afterFirst.ChecksumVerifiedTotal {
		t.Fatalf("checksum verification ran again: before=%d after=%d", afterFirst.ChecksumVerifiedTotal, afterSecond.ChecksumVerifiedTotal)
	}
	if afterSecond.ChecksumSkippedTotal-afterFirst.ChecksumSkippedTotal != 1 {
		t.Fatalf("checksum skips delta=%d want 1", afterSecond.ChecksumSkippedTotal-afterFirst.ChecksumSkippedTotal)
	}
}

func TestTreeLeafLogUnverifiedStateStillChecksChecksum(t *testing.T) {
	reader := &statefulLeafLogPageReader{mapValueReader: newMapValueReader(), state: LeafLogPageReadState{RecordChecksumVerified: true, CacheEntryPresent: true}}
	leafData := make([]byte, page.PageSize)
	leaf := node.NewNode(leafData)
	leaf.SetType(page.PageTypeLeaf)
	leaf.SetPageID(1)
	if err := leaf.AddLeafEntry([]byte("k"), []byte("value"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatalf("AddLeafEntry: %v", err)
	}
	leaf.UpdateChecksum()
	leafData[node.NodeHeaderSize] ^= 0x80

	ptr := page.LeafLogPtr{FileID: 1, Offset: 8, RecordLengthHint: page.PageSize}
	reader.values[ptr.ValuePtr()] = leafData
	tr, _ := newTreeWithLeafLogRoot(t, reader, []byte{}, ptr)

	_, err := tr.GetAppend([]byte("k"), nil)
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("GetAppend error=%v, want checksum mismatch", err)
	}
	if reader.marks != 0 || reader.state.PageChecksumVerified {
		t.Fatalf("corrupt page should not be marked verified: marks=%d state=%+v", reader.marks, reader.state)
	}
}

func TestValidateLeafLogStateRequiresRecordChecksumForChecksumSkip(t *testing.T) {
	before := OuterLeafReadStatsSnapshot()
	leafData := make([]byte, page.PageSize)
	leaf := node.NewNode(leafData)
	leaf.SetType(page.PageTypeLeaf)
	leaf.SetPageID(1)
	if err := leaf.AddLeafEntry([]byte("k"), []byte("value"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatalf("AddLeafEntry: %v", err)
	}
	leaf.UpdateChecksum()
	leafData[node.NodeHeaderSize] ^= 0x80

	var dst node.Node
	ptr := page.LeafLogPtr{FileID: 1, Offset: 8, RecordLengthHint: page.PageSize}
	_, err := validateLeafLogNodeIntoWithState(&dst, leafData, ptr, true, false, LeafLogPageReadState{
		CacheEntryPresent:      true,
		PageChecksumVerified:   true,
		RecordChecksumVerified: false,
	})
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("validate error=%v, want checksum mismatch", err)
	}
	after := OuterLeafReadStatsSnapshot()
	if after.ChecksumVerifiedTotal-before.ChecksumVerifiedTotal != 1 {
		t.Fatalf("checksum verifications delta=%d want 1", after.ChecksumVerifiedTotal-before.ChecksumVerifiedTotal)
	}
	if after.ChecksumSkippedTotal != before.ChecksumSkippedTotal {
		t.Fatalf("checksum skips delta=%d want 0", after.ChecksumSkippedTotal-before.ChecksumSkippedTotal)
	}
}

func TestFixedPointLeafChecksumProof(t *testing.T) {
	ptr := page.LeafLogPtr{FileID: 1, Offset: 8, RecordLengthHint: page.PageSize}
	reader := &statefulLeafLogPageReader{
		mapValueReader: newMapValueReader(),
		state:          LeafLogPageReadState{RecordChecksumVerified: true, CacheEntryPresent: true},
	}
	leafData := make([]byte, page.PageSize)
	leaf := node.NewNode(leafData)
	leaf.SetType(page.PageTypeLeaf)
	leaf.SetPageID(1)
	key := []byte("k")
	if err := leaf.AddLeafEntry(key, []byte("value"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatal(err)
	}
	leaf.UpdateChecksum()
	reader.values[ptr.ValuePtr()] = leafData
	tr, _ := newTreeWithLeafLogRoot(t, reader, nil, ptr)

	keyScratch, leafScratch := make([]byte, 0, page.PageSize), make([]byte, 0, page.PageSize)
	read := func(ref page.LeafLogPtr, dst []byte) ([]byte, LeafLogPageReadState, error) {
		data, _, state, err := reader.ReadLeafLogPageUnsafeToWithState(ref, dst)
		return data, state, err
	}
	mark := func(ref page.LeafLogPtr, checked []byte) {
		if ref != ptr || !bytes.Equal(checked, leafData) {
			t.Fatal("marker received a different page")
		}
		reader.MarkLeafLogPageChecksumVerified(ref)
	}
	before := OuterLeafReadStatsSnapshot()
	for range 2 {
		entry, err := tr.GetEntryWithFixedScratchLeafProof(key, keyScratch, leafScratch, read, mark)
		if err != nil || string(entry.Value) != "value" {
			t.Fatalf("entry=%+v err=%v, want value", entry, err)
		}
	}
	after := OuterLeafReadStatsSnapshot()
	if reader.marks != 1 || after.ChecksumVerifiedTotal-before.ChecksumVerifiedTotal != 1 ||
		after.ChecksumSkippedTotal-before.ChecksumSkippedTotal != 1 {
		t.Fatalf("marks=%d before=%+v after=%+v, want one mark, verification and skip", reader.marks, before, after)
	}

	leafData[node.NodeHeaderSize] ^= 0x80
	tr.pager.SetVerifyOnRead(true)
	_, err := tr.GetEntryWithFixedScratchLeafProof(key, keyScratch, leafScratch, read, mark)
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("strict read error=%v, want checksum mismatch", err)
	}
	tr.pager.SetVerifyOnRead(false)
	reader.state.RecordChecksumVerified = false
	_, err = tr.GetEntryWithFixedScratchLeafProof(key, keyScratch, leafScratch, read, mark)
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("unchecked-record read error=%v, want checksum mismatch", err)
	}
	reader.state.RecordChecksumVerified = true
	reader.state.PageChecksumVerified = false
	_, err = tr.GetEntryWithFixedScratchLeafProof(key, keyScratch, leafScratch, read, mark)
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") || reader.marks != 1 {
		t.Fatalf("unproved page read error=%v marks=%d, want checksum mismatch and no new mark", err, reader.marks)
	}
	leaf.SetType(page.PageTypeInternal)
	leaf.UpdateChecksum()
	_, err = tr.GetEntryWithFixedScratchLeafProof(key, keyScratch, leafScratch, read, mark)
	if err == nil || !strings.Contains(err.Error(), "invalid page type") || reader.marks != 1 {
		t.Fatalf("invalid-page read error=%v marks=%d, want invalid page type and no new mark", err, reader.marks)
	}
}

func TestTreeGetManyAppend_RejectsUndersizedOut(t *testing.T) {
	var tr *Tree
	arena := []byte("keep")
	got, err := tr.GetManyAppend([][]byte{[]byte("k0"), []byte("k1")}, make([][]byte, 1), arena)
	if err == nil || !strings.Contains(err.Error(), "out len 1 < keys len 2") {
		t.Fatalf("GetManyAppend undersized out error=%v, want clear size error", err)
	}
	if !bytes.Equal(got, arena) {
		t.Fatalf("GetManyAppend returned arena %q, want original %q", got, arena)
	}
}

func TestTreeGetManyAppend_ClearsFencePrunedMisses(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatalf("open pager: %v", err)
	}
	defer p.Close()

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("alloc root: %v", err)
	}
	leafID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("alloc leaf: %v", err)
	}
	leafData, err := p.GetForWrite(leafID)
	if err != nil {
		t.Fatalf("get leaf: %v", err)
	}
	leaf := node.NewNode(leafData)
	leaf.SetType(page.PageTypeLeaf)
	leaf.SetPageID(leafID)
	if err := leaf.AddLeafEntry([]byte("k001"), []byte("v001"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatalf("AddLeafEntry: %v", err)
	}
	leaf.UpdateChecksum()

	rootData, err := p.GetForWrite(rootID)
	if err != nil {
		t.Fatalf("get root: %v", err)
	}
	b := node.NewBuilderWithOptions(rootData, page.PageTypeInternal, node.BuilderOptions{InternalBaseDelta: true})
	b.SetPageID(rootID)
	b.SetInternalFenceBounds([]byte("k000"), []byte("k100"))
	if err := b.AddInternalChild([]byte("k000"), leafID); err != nil {
		t.Fatalf("AddInternalChild: %v", err)
	}
	b.FinishNoNode()

	tr := New(p, panicValueReader{}, rootID)
	keys := make([][]byte, getManyLeafGroupMinKeys)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("z%03d", i))
	}
	out := make([][]byte, len(keys))
	for i := range out {
		out[i] = []byte("stale")
	}

	if _, err := tr.GetManyAppend(keys, out, make([]byte, 0, len(keys)*8)); err != nil {
		t.Fatalf("GetManyAppend: %v", err)
	}
	for i, got := range out {
		if got != nil {
			t.Fatalf("out[%d]=%q, want nil for fence-pruned miss", i, got)
		}
	}
}

func TestTreeGetManyAppend_GroupsLeafLogLoads(t *testing.T) {
	tracked := &trackedLeafLogPageReader{trackedValueReader: &trackedValueReader{mapValueReader: newMapValueReader()}}
	leafData := make([]byte, page.PageSize)
	leaf := node.NewNode(leafData)
	leaf.SetType(page.PageTypeLeaf)
	leaf.SetPageID(1)
	pointerValue := []byte("pointer-value")
	pointerValuePtr := tracked.Add(pointerValue)
	want := make(map[string][]byte)
	for i := 0; i < getManyLeafGroupMinKeys+16; i++ {
		key := []byte(fmt.Sprintf("k%03d", i))
		value := []byte(fmt.Sprintf("v%03d", i))
		flags := byte(node.FlagInline)
		ptr := page.ValuePtr{}
		switch i {
		case 0:
			value = nil
			flags = node.FlagPointer
			ptr = pointerValuePtr
			want[string(key)] = pointerValue
		case 4:
			value = nil
			want[string(key)] = []byte{}
		default:
			want[string(key)] = value
		}
		if err := leaf.AddLeafEntry(key, value, flags, ptr); err != nil {
			t.Fatalf("AddLeafEntry(%q): %v", key, err)
		}
	}
	leaf.UpdateChecksum()

	ptr := page.LeafLogPtr{FileID: 1, Offset: 8, RecordLengthHint: page.PageSize}
	tracked.values[ptr.ValuePtr()] = leafData
	tr, _ := newTreeWithLeafLogRoot(t, tracked, []byte{}, ptr)

	keys := make([][]byte, 0, getManyLeafGroupMinKeys+20)
	keys = append(keys, []byte("k001"), []byte("missing"), []byte("k002"), []byte("k001"), []byte("k000"), []byte("k004"))
	for i := 3; len(keys) < getManyLeafGroupMinKeys+20; i++ {
		keys = append(keys, []byte(fmt.Sprintf("k%03d", i)))
	}
	out := make([][]byte, len(keys))
	before := GetManyReadStatsSnapshot()
	arena, err := tr.GetManyAppend(keys, out, make([]byte, 0, len(keys)*8))
	if err != nil {
		t.Fatalf("GetManyAppend: %v", err)
	}
	if len(arena) == 0 {
		t.Fatal("expected arena-backed values")
	}
	if tracked.leafLogPageCalls != 1 {
		t.Fatalf("leaf-log page loads=%d, want 1 grouped load", tracked.leafLogPageCalls)
	}
	if out[1] != nil {
		t.Fatalf("missing key out[1]=%q, want nil", out[1])
	}
	for i, key := range keys {
		if i == 1 {
			continue
		}
		if !bytes.Equal(out[i], want[string(key)]) {
			t.Fatalf("out[%d] for key %q=%q want %q", i, key, out[i], want[string(key)])
		}
	}
	if !bytes.Equal(out[4], pointerValue) {
		t.Fatalf("pointer-backed grouped value=%q want %q", out[4], pointerValue)
	}
	if out[5] == nil || len(out[5]) != 0 {
		t.Fatalf("empty grouped value=%q, want non-nil empty", out[5])
	}
	if tracked.readUnsafeAppendCalls == 0 {
		t.Fatal("expected grouped pointer value to use append-style pointer read")
	}
	out[0][0] = 'X'
	if !bytes.Equal(out[3], want[string(keys[3])]) {
		t.Fatalf("duplicate value aliased after mutation: got %q want %q", out[3], want[string(keys[3])])
	}
	after := GetManyReadStatsSnapshot()
	if after.GroupedCallsTotal-before.GroupedCallsTotal != 1 {
		t.Fatalf("grouped calls delta=%d, want 1", after.GroupedCallsTotal-before.GroupedCallsTotal)
	}
	if after.LeafLoadsSavedTotal <= before.LeafLoadsSavedTotal {
		t.Fatalf("expected leaf-load savings counter to increase: before=%d after=%d", before.LeafLoadsSavedTotal, after.LeafLoadsSavedTotal)
	}
}

func TestTreeGet(t *testing.T) {
	// Setup Pager
	dir := t.TempDir()
	idxPath := filepath.Join(dir, "index.db")
	p, err := pager.Open(idxPath, 65536) // 64KB chunk (safe for 16KB pages)
	if err != nil {
		t.Fatalf("Pager open failed: %v", err)
	}
	defer p.Close()

	vr := newMapValueReader()

	// Alloc Pages
	// 0: Internal (Root)
	// 1: Leaf (Left)
	// 2: Leaf (Right)
	p0, _ := p.Alloc(1)
	p1, _ := p.Alloc(1)
	p2, _ := p.Alloc(1)

	if p0 != 0 || p1 != 1 || p2 != 2 {
		t.Fatalf("Unexpected page IDs: %d, %d, %d", p0, p1, p2)
	}

	// Build Leaf 1 (Keys "10", "40")
	data1, _ := p.Get(1)
	n1 := node.NewNode(data1)
	n1.SetType(page.PageTypeLeaf)
	n1.SetPageID(1)
	n1.AddLeafEntry([]byte("10"), []byte("val10"), node.FlagInline, page.ValuePtr{})
	n1.AddLeafEntry([]byte("40"), []byte("val40"), node.FlagInline, page.ValuePtr{})
	n1.UpdateChecksum()

	// Build Leaf 2 (Key "60", "huge")
	data2, _ := p.Get(2)
	n2 := node.NewNode(data2)
	n2.SetType(page.PageTypeLeaf)
	n2.SetPageID(2)
	n2.AddLeafEntry([]byte("60"), []byte("val60"), node.FlagInline, page.ValuePtr{})

	// Add Huge Value
	hugeVal := bytes.Repeat([]byte("A"), 1000)
	ptr := vr.Add(hugeVal)
	n2.AddLeafEntry([]byte("huge"), nil, node.FlagPointer, ptr)
	n2.UpdateChecksum()

	// Build Root (Internal)
	// Children:
	// Key "00" -> Page 1 (Covers < "50")
	// Key "50" -> Page 2 (Covers >= "50")
	data0, _ := p.Get(0)
	n0 := node.NewNode(data0)
	n0.SetType(page.PageTypeInternal)
	n0.SetPageID(0)
	n0.AddInternalChild([]byte("00"), 1)
	n0.AddInternalChild([]byte("50"), 2)
	n0.UpdateChecksum()

	// Init Tree
	tr := New(p, vr, 0)

	// Tests
	cases := []struct {
		Key string
		Val []byte
		Err error
	}{
		{"10", []byte("val10"), nil},
		{"40", []byte("val40"), nil},
		{"60", []byte("val60"), nil},
		{"99", nil, ErrKeyNotFound},
		{"huge", hugeVal, nil},
	}

	for _, c := range cases {
		val, err := tr.Get([]byte(c.Key))
		if err != c.Err {
			t.Errorf("Get(%s): expected error %v, got %v", c.Key, c.Err, err)
		}
		if c.Err == nil && !bytes.Equal(val, c.Val) {
			t.Errorf("Get(%s): value mismatch", c.Key) // Don't print huge val
		}
	}
}

func TestTreeGet_UsesAppendReaderForPointersAndReturnsSafeCopy(t *testing.T) {
	dir := t.TempDir()
	idxPath := filepath.Join(dir, "index.db")
	p, err := pager.Open(idxPath, 65536)
	if err != nil {
		t.Fatalf("Pager open failed: %v", err)
	}
	defer p.Close()

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc root: %v", err)
	}
	tracked := &trackedValueReader{mapValueReader: newMapValueReader()}
	expected := []byte("pointer-value")
	ptr := tracked.Add(expected)

	rootData, err := p.Get(rootID)
	if err != nil {
		t.Fatalf("Get root page: %v", err)
	}
	root := node.NewNode(rootData)
	root.SetType(page.PageTypeLeaf)
	root.SetPageID(rootID)
	root.AddLeafEntry([]byte("k"), nil, node.FlagPointer, ptr)
	root.UpdateChecksum()

	tr := New(p, tracked, rootID)
	got, err := tr.Get([]byte("k"))
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if !bytes.Equal(got, expected) {
		t.Fatalf("unexpected value: %q", got)
	}
	if tracked.readUnsafeAppendCalls != 1 {
		t.Fatalf("expected ReadUnsafeAppend to be used once, got %d", tracked.readUnsafeAppendCalls)
	}
	if tracked.readUnsafeCalls != 0 {
		t.Fatalf("expected ReadUnsafe to be bypassed, got %d", tracked.readUnsafeCalls)
	}

	got[0] = 'X'
	gotAgain, err := tr.Get([]byte("k"))
	if err != nil {
		t.Fatalf("Get second read failed: %v", err)
	}
	if !bytes.Equal(gotAgain, expected) {
		t.Fatalf("Get should return a safe copy, got %q", gotAgain)
	}

	// Regression: caller-provided dst commonly has spare capacity.
	// GetAppend must not panic when probing in-place append reuse.
	prefixed := make([]byte, 1, 32)
	prefixed[0] = 'x'
	gotAppend, err := tr.GetAppend([]byte("k"), prefixed)
	if err != nil {
		t.Fatalf("GetAppend failed: %v", err)
	}
	if string(gotAppend) != "xpointer-value" {
		t.Fatalf("unexpected appended value: %q", gotAppend)
	}
}

func TestTreeGet_ZeroLengthValueReturnsNonNilEmpty(t *testing.T) {
	dir := t.TempDir()
	idxPath := filepath.Join(dir, "index.db")
	p, err := pager.Open(idxPath, 65536)
	if err != nil {
		t.Fatalf("Pager open failed: %v", err)
	}
	defer p.Close()

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc root: %v", err)
	}
	rootData, err := p.Get(rootID)
	if err != nil {
		t.Fatalf("Get root page: %v", err)
	}
	root := node.NewNode(rootData)
	root.SetType(page.PageTypeLeaf)
	root.SetPageID(rootID)
	root.AddLeafEntry([]byte("empty"), []byte{}, node.FlagInline, page.ValuePtr{})
	root.UpdateChecksum()

	tr := New(p, newMapValueReader(), rootID)
	got, err := tr.Get([]byte("empty"))
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got == nil || len(got) != 0 {
		t.Fatalf("expected non-nil zero-length value, got %#v", got)
	}
}

func TestTreeGetAppend_AppendsAndUsesAppendReaderForPointers(t *testing.T) {
	dir := t.TempDir()
	idxPath := filepath.Join(dir, "index.db")
	p, err := pager.Open(idxPath, 65536)
	if err != nil {
		t.Fatalf("Pager open failed: %v", err)
	}
	defer p.Close()

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc root: %v", err)
	}
	tracked := &trackedValueReader{mapValueReader: newMapValueReader()}
	ptr := tracked.Add([]byte("pointer-value"))

	rootData, err := p.Get(rootID)
	if err != nil {
		t.Fatalf("Get root page: %v", err)
	}
	root := node.NewNode(rootData)
	root.SetType(page.PageTypeLeaf)
	root.SetPageID(rootID)
	root.AddLeafEntry([]byte("k"), nil, node.FlagPointer, ptr)
	root.UpdateChecksum()

	tr := New(p, tracked, rootID)
	got, err := tr.GetAppend([]byte("k"), []byte("prefix:"))
	if err != nil {
		t.Fatalf("GetAppend failed: %v", err)
	}
	if string(got) != "prefix:pointer-value" {
		t.Fatalf("unexpected value: %q", got)
	}
	if tracked.readUnsafeAppendCalls != 1 {
		t.Fatalf("expected ReadUnsafeAppend to be used once, got %d", tracked.readUnsafeAppendCalls)
	}
	if tracked.readUnsafeCalls != 0 {
		t.Fatalf("expected ReadUnsafe to be bypassed, got %d calls", tracked.readUnsafeCalls)
	}
}

func TestTreeGetAppend_UsesAppendReaderForLeafRefPages(t *testing.T) {
	tracked := &trackedValueReader{mapValueReader: newMapValueReader()}

	leafData := make([]byte, page.PageSize)
	leaf := node.NewNode(leafData)
	leaf.SetType(page.PageTypeLeaf)
	leaf.SetPageID(1)
	leaf.AddLeafEntry([]byte("k"), []byte("v"), node.FlagInline, page.ValuePtr{})
	leaf.UpdateChecksum()

	ptr := page.LeafLogPtr{
		FileID: 1,
		Offset: 8,
	}
	tracked.values[ptr.ValuePtr()] = append([]byte(nil), leafData...)

	tr, closeTree := newTreeWithLeafLogRoot(t, tracked, []byte{}, ptr)
	defer closeTree()
	got, err := tr.GetAppend([]byte("k"), nil)
	if err != nil {
		t.Fatalf("GetAppend failed: %v", err)
	}
	if string(got) != "v" {
		t.Fatalf("unexpected value: %q", got)
	}
	if tracked.readUnsafeAppendCalls != 1 {
		t.Fatalf("expected ReadUnsafeAppend to be used once, got %d", tracked.readUnsafeAppendCalls)
	}
	if tracked.readUnsafeCalls != 0 {
		t.Fatalf("expected ReadUnsafe to be bypassed, got %d calls", tracked.readUnsafeCalls)
	}
}

func TestTreeGetAppend_UsesLeafLogPageReaderForLeafRefPages(t *testing.T) {
	tracked := &trackedLeafLogPageReader{
		trackedValueReader: &trackedValueReader{mapValueReader: newMapValueReader()},
	}

	leafData := make([]byte, page.PageSize)
	leaf := node.NewNode(leafData)
	leaf.SetType(page.PageTypeLeaf)
	leaf.SetPageID(1)
	leaf.AddLeafEntry([]byte("k"), []byte("v"), node.FlagInline, page.ValuePtr{})
	leaf.UpdateChecksum()

	ptr := page.LeafLogPtr{
		FileID: 1,
		Offset: 8,
	}
	tracked.values[ptr.ValuePtr()] = append([]byte(nil), leafData...)

	tr, closeTree := newTreeWithLeafLogRoot(t, tracked, []byte{}, ptr)
	defer closeTree()
	got, err := tr.GetAppend([]byte("k"), nil)
	if err != nil {
		t.Fatalf("GetAppend failed: %v", err)
	}
	if string(got) != "v" {
		t.Fatalf("unexpected value: %q", got)
	}
	if tracked.leafLogPageCalls != 1 {
		t.Fatalf("expected ReadLeafLogPageUnsafeTo to be used once, got %d", tracked.leafLogPageCalls)
	}
	if tracked.readUnsafeAppendCalls != 0 {
		t.Fatalf("expected generic ReadUnsafeAppend to be bypassed, got %d", tracked.readUnsafeAppendCalls)
	}
	if tracked.readUnsafeCalls != 0 {
		t.Fatalf("expected generic ReadUnsafe to be bypassed, got %d", tracked.readUnsafeCalls)
	}
	gotUnsafe, err := tr.GetUnsafe([]byte("k"))
	if err != nil {
		t.Fatalf("GetUnsafe failed: %v", err)
	}
	if string(gotUnsafe) != "v" {
		t.Fatalf("unexpected unsafe value: %q", gotUnsafe)
	}
	if tracked.leafLogPageCalls != 2 {
		t.Fatalf("expected ReadLeafLogPageUnsafeTo to cover GetUnsafe too, got %d calls", tracked.leafLogPageCalls)
	}
}

func TestTreeGetAppend_LeafRefChecksumPolicyHonored(t *testing.T) {
	makeCorruptLeaf := func() []byte {
		leafData := make([]byte, page.PageSize)
		leaf := node.NewNode(leafData)
		leaf.SetType(page.PageTypeLeaf)
		leaf.SetPageID(1)
		leaf.AddLeafEntry([]byte("k"), []byte("v"), node.FlagInline, page.ValuePtr{})
		leaf.UpdateChecksum()
		// Corrupt checksum field only (header bytes [8,12)).
		leafData[8] ^= 0x01
		return leafData
	}

	buildTree := func(checksumEnabled bool) *Tree {
		tracked := &trackedValueReaderWithChecksumMode{
			trackedValueReader:  &trackedValueReader{mapValueReader: newMapValueReader()},
			readChecksumEnabled: checksumEnabled,
		}
		ptr := page.LeafLogPtr{
			FileID: 1,
			Offset: 8,
		}
		tracked.values[ptr.ValuePtr()] = makeCorruptLeaf()
		tr, _ := newTreeWithLeafLogRoot(t, tracked, []byte{}, ptr)
		return tr
	}

	t.Run("verify_enabled", func(t *testing.T) {
		tr := buildTree(true)
		_, err := tr.GetAppend([]byte("k"), nil)
		if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("expected checksum mismatch, got %v", err)
		}
	})

	t.Run("verify_disabled", func(t *testing.T) {
		tr := buildTree(false)
		got, err := tr.GetAppend([]byte("k"), nil)
		if err != nil {
			t.Fatalf("GetAppend failed: %v", err)
		}
		if string(got) != "v" {
			t.Fatalf("unexpected value: %q", got)
		}
	})
}

func TestTreeGetUnsafe_UsesUnsafeReaderForPointers(t *testing.T) {
	dir := t.TempDir()
	idxPath := filepath.Join(dir, "index.db")
	p, err := pager.Open(idxPath, 65536)
	if err != nil {
		t.Fatalf("Pager open failed: %v", err)
	}
	defer p.Close()

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc root: %v", err)
	}
	tracked := &trackedValueReader{mapValueReader: newMapValueReader()}
	ptr := tracked.Add([]byte("pointer-value"))

	rootData, err := p.Get(rootID)
	if err != nil {
		t.Fatalf("Get root page: %v", err)
	}
	root := node.NewNode(rootData)
	root.SetType(page.PageTypeLeaf)
	root.SetPageID(rootID)
	root.AddLeafEntry([]byte("k"), nil, node.FlagPointer, ptr)
	root.UpdateChecksum()

	tr := New(p, tracked, rootID)
	got, err := tr.GetUnsafe([]byte("k"))
	if err != nil {
		t.Fatalf("GetUnsafe failed: %v", err)
	}
	if string(got) != "pointer-value" {
		t.Fatalf("unexpected value: %q", got)
	}
	if tracked.readUnsafeCalls != 1 {
		t.Fatalf("expected ReadUnsafe to be used once, got %d", tracked.readUnsafeCalls)
	}
	if tracked.readUnsafeAppendCalls != 0 {
		t.Fatalf("expected ReadUnsafeAppend to be bypassed, got %d calls", tracked.readUnsafeAppendCalls)
	}
}

func TestTreeGet_InternalFenceBoundsPrunesOutOfRange(t *testing.T) {
	dir := t.TempDir()
	idxPath := filepath.Join(dir, "index.db")
	p, err := pager.Open(idxPath, 65536)
	if err != nil {
		t.Fatalf("Pager open failed: %v", err)
	}
	defer p.Close()

	if _, err := p.Alloc(1); err != nil {
		t.Fatalf("Alloc: %v", err)
	}

	data0, _ := p.Get(0)
	b := node.NewBuilderWithOptions(data0, page.PageTypeInternal, node.BuilderOptions{
		InternalBaseDelta: true,
	})
	b.SetPageID(0)
	b.SetInternalFenceBounds([]byte("10"), []byte("20"))
	if err := b.AddInternalChild([]byte("10"), 9999); err != nil {
		t.Fatalf("AddInternalChild: %v", err)
	}
	b.Finish()

	tr := New(p, panicValueReader{}, 0)

	if _, err := tr.Get([]byte("05")); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound for below-low query, got %v", err)
	}
	if _, err := tr.Get([]byte("20")); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound for high-bound query, got %v", err)
	}
	if _, err := tr.Get([]byte("15")); err == ErrKeyNotFound || err == nil {
		t.Fatalf("expected in-fence query to descend and fail differently, got %v", err)
	}
}

func TestTreeGetManyViewAndAppend_PagerDirectZeroAlloc(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 256*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer p.Close()

	// Reserve meta pages 0, 1.
	if _, err := p.Alloc(2); err != nil {
		t.Fatalf("Alloc meta: %v", err)
	}

	vr := newMapValueReader()
	ptrVal := []byte("pointer-backed-value-payload")
	valPtr := vr.Add(ptrVal)

	// Build 4 leaves with inline, empty, tombstone, and pointer entries.
	const numLeaves = 4
	const keysPerLeaf = 32
	leafIDs := make([]uint64, numLeaves)
	leafMins := make([][]byte, numLeaves)
	allKeys := make([][]byte, 0, numLeaves*keysPerLeaf)
	want := make(map[string][]byte)
	wantFound := make(map[string]bool)

	for l := 0; l < numLeaves; l++ {
		pid, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc leaf: %v", err)
		}
		buf := make([]byte, page.PageSize)
		lb := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{LeafPrefixCompression: true})
		lb.SetPageID(pid)
		for j := 0; j < keysPerLeaf; j++ {
			idx := l*keysPerLeaf + j
			k := []byte(fmt.Sprintf("tenant/prod/item/%04d/%02d", l, j))
			if j == 0 {
				leafMins[l] = k
			}
			allKeys = append(allKeys, k)
			switch idx % 8 {
			case 0:
				// Pointer value
				if err := lb.AddLeafEntry(k, nil, node.FlagPointer, valPtr); err != nil {
					t.Fatalf("AddLeafEntry ptr: %v", err)
				}
				want[string(k)] = ptrVal
				wantFound[string(k)] = true
			case 1:
				// Empty inline value
				if err := lb.AddLeafEntry(k, nil, node.FlagInline, page.ValuePtr{}); err != nil {
					t.Fatalf("AddLeafEntry empty: %v", err)
				}
				want[string(k)] = []byte{}
				wantFound[string(k)] = true
			case 2:
				// Tombstone
				if err := lb.AddLeafEntry(k, nil, node.FlagTombstone, page.ValuePtr{}); err != nil {
					t.Fatalf("AddLeafEntry tombstone: %v", err)
				}
				wantFound[string(k)] = false
			default:
				v := []byte(fmt.Sprintf("val-%06d", idx))
				if err := lb.AddLeafEntry(k, v, node.FlagInline, page.ValuePtr{}); err != nil {
					t.Fatalf("AddLeafEntry inline: %v", err)
				}
				want[string(k)] = v
				wantFound[string(k)] = true
			}
		}
		lb.Finish()
		if err := p.Write(pid, buf); err != nil {
			t.Fatalf("Write leaf: %v", err)
		}
		leafIDs[l] = pid
	}

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc root: %v", err)
	}
	rootBuf := make([]byte, page.PageSize)
	rb := node.NewBuilderWithOptions(rootBuf, page.PageTypeInternal, node.BuilderOptions{InternalBaseDelta: true})
	rb.SetPageID(rootID)
	rb.SetInternalFenceBounds(leafMins[0], []byte("tenant/prod/item/9999"))
	for l := 0; l < numLeaves; l++ {
		if err := rb.AddInternalChild(leafMins[l], leafIDs[l]); err != nil {
			t.Fatalf("AddInternalChild: %v", err)
		}
	}
	rb.Finish()
	if err := p.Write(rootID, rootBuf); err != nil {
		t.Fatalf("Write root: %v", err)
	}

	tr := New(p, vr, rootID)

	// Build a batch >= getManyLeafGroupMinKeys starting with fence-pruned missing keys,
	// then present inline, empty, tombstone, pointer, and in-range missing keys.
	largeKeys := make([][]byte, 0, getManyLeafGroupMinKeys+32)
	largeKeys = append(largeKeys, []byte("aaa-below-fence"), []byte("zzz-above-fence"))
	largeKeys = append(largeKeys, allKeys[:getManyLeafGroupMinKeys+20]...)
	largeKeys = append(largeKeys, []byte("tenant/prod/item/0001/99-missing"))

	smallKeys := largeKeys[:16]

	for _, tc := range []struct {
		name string
		keys [][]byte
	}{
		{name: "small_batch", keys: smallKeys},
		{name: "large_batch", keys: largeKeys},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := GetManyReadStatsSnapshot()
			seen := make([]bool, len(tc.keys))
			err := tr.GetManyView(tc.keys, func(i int, key, value []byte, found bool) error {
				if seen[i] {
					return fmt.Errorf("duplicate callback for index %d", i)
				}
				seen[i] = true
				if !bytes.Equal(key, tc.keys[i]) {
					return fmt.Errorf("key mismatch at %d", i)
				}
				expFound := wantFound[string(key)]
				if found != expFound {
					return fmt.Errorf("index %d key %q found=%v want %v", i, key, found, expFound)
				}
				if expFound {
					if value == nil {
						return fmt.Errorf("index %d key %q value=nil want non-nil", i, key)
					}
					if !bytes.Equal(value, want[string(key)]) {
						return fmt.Errorf("index %d key %q value=%q want %q", i, key, value, want[string(key)])
					}
				} else if value != nil {
					return fmt.Errorf("index %d key %q missing value=%q want nil", i, key, value)
				}
				return nil
			})
			if err != nil {
				t.Fatalf("GetManyView: %v", err)
			}
			for i, ok := range seen {
				if !ok {
					t.Fatalf("missed callback for index %d", i)
				}
			}
			after := GetManyReadStatsSnapshot()
			if after.FallbackCallsTotal-before.FallbackCallsTotal != 1 {
				t.Fatalf("FallbackCallsTotal delta=%d want 1", after.FallbackCallsTotal-before.FallbackCallsTotal)
			}
			if after.GroupedCallsTotal-before.GroupedCallsTotal != 0 {
				t.Fatalf("GroupedCallsTotal delta=%d want 0", after.GroupedCallsTotal-before.GroupedCallsTotal)
			}

			out := make([][]byte, len(tc.keys))
			for i := range out {
				out[i] = []byte("stale")
			}
			arena := make([]byte, 0, len(tc.keys)*64)
			arena, err = tr.GetManyAppend(tc.keys, out, arena)
			if err != nil {
				t.Fatalf("GetManyAppend: %v", err)
			}
			for i, k := range tc.keys {
				expFound := wantFound[string(k)]
				if !expFound {
					if out[i] != nil {
						t.Fatalf("GetManyAppend out[%d]=%q want nil", i, out[i])
					}
					continue
				}
				if out[i] == nil || !bytes.Equal(out[i], want[string(k)]) {
					t.Fatalf("GetManyAppend out[%d]=%q want %q", i, out[i], want[string(k)])
				}
			}
		})
	}

	// Verify 0 allocs/op on warm pager inline batch (small and large).
	inlineOnly := make([][]byte, 0, getManyLeafGroupMinKeys+8)
	for _, k := range allKeys {
		if wantFound[string(k)] && !bytes.Equal(want[string(k)], ptrVal) {
			inlineOnly = append(inlineOnly, k)
		}
	}
	if len(inlineOnly) < getManyLeafGroupMinKeys+4 {
		t.Fatalf("need at least %d inline keys, got %d", getManyLeafGroupMinKeys+4, len(inlineOnly))
	}
	for _, tc := range []struct {
		name string
		keys [][]byte
	}{
		{name: "view_small_0alloc", keys: inlineOnly[:16]},
		{name: "view_large_0alloc", keys: inlineOnly[:getManyLeafGroupMinKeys+4]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Warm route cache.
			if err := tr.GetManyView(tc.keys, func(int, []byte, []byte, bool) error { return nil }); err != nil {
				t.Fatalf("warm GetManyView: %v", err)
			}
			var sink int
			allocs := testing.AllocsPerRun(200, func() {
				if err := tr.GetManyView(tc.keys, func(_ int, _, val []byte, found bool) error {
					if found {
						sink += len(val)
					}
					return nil
				}); err != nil {
					t.Fatalf("GetManyView: %v", err)
				}
			})
			if allocs != 0 {
				t.Fatalf("GetManyView(%s) allocs/op = %v, want 0 (sink=%d)", tc.name, allocs, sink)
			}
		})
	}

	t.Run("append_large_0alloc", func(t *testing.T) {
		batch := inlineOnly[:getManyLeafGroupMinKeys+4]
		out := make([][]byte, len(batch))
		arena := make([]byte, 0, len(batch)*64)
		allocs := testing.AllocsPerRun(200, func() {
			var err error
			arena, err = tr.GetManyAppend(batch, out, arena[:0])
			if err != nil {
				t.Fatalf("GetManyAppend: %v", err)
			}
		})
		if allocs != 0 {
			t.Fatalf("GetManyAppend(large) allocs/op = %v, want 0", allocs)
		}
	})
}

func TestTreeGetManyViewAndAppend_MixedLeafLogAndPager(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer p.Close()

	if _, err := p.Alloc(2); err != nil {
		t.Fatalf("Alloc meta: %v", err)
	}
	pagerLeafID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc pager leaf: %v", err)
	}
	llMidID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc ll mid: %v", err)
	}
	pagerMidID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc pager mid: %v", err)
	}
	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc root: %v", err)
	}

	// Build leaf-log leaf for keys "a000".."a039"
	tracked := &trackedLeafLogPageReader{trackedValueReader: &trackedValueReader{mapValueReader: newMapValueReader()}}
	llBuf := make([]byte, page.PageSize)
	llLeaf := node.NewNode(llBuf)
	llLeaf.SetType(page.PageTypeLeaf)
	llLeaf.SetPageID(10)
	for i := 0; i < 40; i++ {
		k := []byte(fmt.Sprintf("a%03d", i))
		v := []byte(fmt.Sprintf("va%03d", i))
		if err := llLeaf.AddLeafEntry(k, v, node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry ll: %v", err)
		}
	}
	llLeaf.UpdateChecksum()
	llPtr := page.LeafLogPtr{FileID: 1, Offset: 16, RecordLengthHint: page.PageSize}
	tracked.values[llPtr.ValuePtr()] = llBuf

	// Build pager leaf for keys "b000".."b039"
	pBuf := make([]byte, page.PageSize)
	pLeaf := node.NewNode(pBuf)
	pLeaf.SetType(page.PageTypeLeaf)
	pLeaf.SetPageID(pagerLeafID)
	for i := 0; i < 40; i++ {
		k := []byte(fmt.Sprintf("b%03d", i))
		v := []byte(fmt.Sprintf("vb%03d", i))
		if err := pLeaf.AddLeafEntry(k, v, node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry pager: %v", err)
		}
	}
	pLeaf.UpdateChecksum()
	if err := p.Write(pagerLeafID, pBuf); err != nil {
		t.Fatalf("Write pager leaf: %v", err)
	}

	// Mid internal 1: points to LeafLogChildRef
	llMidBuf := make([]byte, page.PageSize)
	llMid := node.NewBuilder(llMidBuf, page.PageTypeInternal)
	llMid.SetPageID(llMidID)
	if err := llMid.AddInternalChildRef([]byte("a000"), page.LeafLogChildRef(llPtr)); err != nil {
		t.Fatalf("AddInternalChildRef ll: %v", err)
	}
	llMid.Finish()
	if err := p.Write(llMidID, llMidBuf); err != nil {
		t.Fatalf("Write ll mid: %v", err)
	}

	// Mid internal 2: points to PageChildRef
	pagerMidBuf := make([]byte, page.PageSize)
	pagerMid := node.NewBuilder(pagerMidBuf, page.PageTypeInternal)
	pagerMid.SetPageID(pagerMidID)
	if err := pagerMid.AddInternalChildRef([]byte("b000"), page.PageChildRef(pagerLeafID)); err != nil {
		t.Fatalf("AddInternalChildRef pager: %v", err)
	}
	pagerMid.Finish()
	if err := p.Write(pagerMidID, pagerMidBuf); err != nil {
		t.Fatalf("Write pager mid: %v", err)
	}

	// Root internal node pointing to both mid internal nodes + fence bounds.
	rootBuf := make([]byte, page.PageSize)
	rb := node.NewBuilderWithOptions(rootBuf, page.PageTypeInternal, node.BuilderOptions{InternalBaseDelta: true})
	rb.SetPageID(rootID)
	rb.SetInternalFenceBounds([]byte("a000"), []byte("c000"))
	if err := rb.AddInternalChild([]byte("a000"), llMidID); err != nil {
		t.Fatalf("AddInternalChild llMid: %v", err)
	}
	if err := rb.AddInternalChild([]byte("b000"), pagerMidID); err != nil {
		t.Fatalf("AddInternalChild pagerMid: %v", err)
	}
	rootNode := rb.Finish()
	low, high, ok, err := rootNode.InternalFenceBounds()
	if err != nil || !ok || string(low) != "a000" || string(high) != "c000" {
		t.Fatalf("root InternalFenceBounds=(%q, %q, ok=%v, err=%v), want (a000, c000, ok=true, err=nil)", low, high, ok, err)
	}
	if err := p.Write(rootID, rootBuf); err != nil {
		t.Fatalf("Write root: %v", err)
	}

	tr := New(p, tracked, rootID)

	// Leading fence-pruned miss, then leaf-log keys, then pager keys -> triggers
	// mid-batch fallback from grouped leaf-log to direct pager without duplicating
	// callbacks for the leading misses!
	keys := make([][]byte, 0, getManyLeafGroupMinKeys+16)
	keys = append(keys, []byte("000-miss"), []byte("zzz-miss"))
	for i := 0; i < 40; i++ {
		keys = append(keys, []byte(fmt.Sprintf("a%03d", i)))
	}
	for i := 0; i < 38; i++ {
		keys = append(keys, []byte(fmt.Sprintf("b%03d", i)))
	}

	counts := make([]int, len(keys))
	err = tr.GetManyView(keys, func(i int, key, val []byte, found bool) error {
		counts[i]++
		if !bytes.Equal(key, keys[i]) {
			return fmt.Errorf("index %d key=%q want %q", i, key, keys[i])
		}
		if i < 2 {
			if found || val != nil {
				return fmt.Errorf("index %d should be missing", i)
			}
			return nil
		}
		wantVal := "v" + string(keys[i])
		if !found || string(val) != wantVal {
			return fmt.Errorf("index %d key=%q got=%q want=%q found=%v", i, key, val, wantVal, found)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("GetManyView mixed: %v", err)
	}
	for i, c := range counts {
		if c != 1 {
			t.Fatalf("index %d visited %d times, want 1", i, c)
		}
	}

	out := make([][]byte, len(keys))
	for i := range out {
		out[i] = []byte("stale")
	}
	if _, err := tr.GetManyAppend(keys, out, make([]byte, 0, len(keys)*16)); err != nil {
		t.Fatalf("GetManyAppend mixed: %v", err)
	}
	for i, k := range keys {
		if i < 2 {
			if out[i] != nil {
				t.Fatalf("GetManyAppend mixed out[%d]=%q want nil", i, out[i])
			}
			continue
		}
		if string(out[i]) != "v"+string(k) {
			t.Fatalf("GetManyAppend mixed out[%d]=%q want %q", i, out[i], "v"+string(k))
		}
	}
}

func BenchmarkTreeGetManyView_PagerLeaves(b *testing.B) {
	tt := buildTestThreeLevelVarlenTree(b, node.BuilderOptions{InternalBaseDelta: true}, true)
	for _, batchSize := range []int{16, 128} {
		keys := make([][]byte, batchSize)
		for i := range keys {
			keys[i] = tt.keys[(i*7)%len(tt.keys)]
		}
		// Warm route cache.
		if err := tt.tree.GetManyView(keys, func(int, []byte, []byte, bool) error { return nil }); err != nil {
			b.Fatalf("warm GetManyView: %v", err)
		}
		b.Run(fmt.Sprintf("batch_%d", batchSize), func(b *testing.B) {
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := tt.tree.GetManyView(keys, func(_ int, _, val []byte, found bool) error {
					if found {
						sink += len(val)
					}
					return nil
				}); err != nil {
					b.Fatalf("GetManyView: %v", err)
				}
			}
			_ = sink
		})
	}
}
