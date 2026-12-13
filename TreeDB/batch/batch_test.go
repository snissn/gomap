package batch

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func TestBatchPreWrite(t *testing.T) {
	reader := newMapValueReader()
	b := New(reader, page.DefaultInlineThreshold)

	// Case 1: Inline Value
	smallKey := []byte("small")
	smallVal := []byte("value")
	if err := b.Set(smallKey, smallVal); err != nil {
		t.Fatalf("Set small failed: %v", err)
	}

	entry, ok := b.Ops()[string(smallKey)]
	if !ok {
		t.Fatal("Small key not found in batch")
	}
	if entry.IsPtr {
		t.Error("Expected inline value, got pointer")
	}
	if !bytes.Equal(entry.Value, smallVal) {
		t.Errorf("Value mismatch: got %s, want %s", entry.Value, smallVal)
	}

	// Case 2: Large Value (> 256 bytes) must use pointer API.
	largeKey := []byte("large")
	largeVal := bytes.Repeat([]byte("A"), page.DefaultInlineThreshold+10)
	if err := b.Set(largeKey, largeVal); err == nil {
		t.Fatalf("expected ErrValueTooLarge when setting large value")
	}

	ptr := reader.Add(largeVal)
	if err := b.SetPointer(largeKey, ptr); err != nil {
		t.Fatalf("SetPointer failed: %v", err)
	}

	entry, ok = b.Ops()[string(largeKey)]
	if !ok {
		t.Fatal("Large key not found in batch")
	}
	if !entry.IsPtr {
		t.Error("Expected pointer value, got inline")
	}

	// Case 3: Delete
	delKey := []byte("del")
	if err := b.Delete(delKey); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	entry, ok = b.Ops()[string(delKey)]
	if !ok {
		t.Fatal("Delete key not found")
	}
	if entry.Type != OpDelete {
		t.Errorf("Expected OpDelete, got %v", entry.Type)
	}
}

func TestBatchIsEmpty(t *testing.T) {
	if !((*Batch)(nil)).IsEmpty() {
		t.Fatalf("nil batch should be empty")
	}
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })
	if !b.IsEmpty() {
		t.Fatalf("new batch should be empty")
	}
	if err := b.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if b.IsEmpty() {
		t.Fatalf("batch with queued op should not be empty")
	}
	_ = b.SortedEntries()
	if b.IsEmpty() {
		t.Fatalf("batch remains non-empty after sorting entries")
	}
	b.Reset()
	if !b.IsEmpty() {
		t.Fatalf("reset batch should be empty")
	}
}

func TestBatchSortedEntriesMemoizesCompactionUntilMutation(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })

	if err := b.Set([]byte("a"), []byte("old")); err != nil {
		t.Fatalf("Set old: %v", err)
	}
	if err := b.Set([]byte("a"), []byte("new")); err != nil {
		t.Fatalf("Set new: %v", err)
	}
	if b.compacted {
		t.Fatalf("batch compacted before SortedEntries")
	}

	first := b.SortedEntries()
	if len(first) != 1 {
		t.Fatalf("first len=%d want 1", len(first))
	}
	if got := string(first[0].Value); got != "new" {
		t.Fatalf("first value=%q want new", got)
	}
	if !b.sorted || !b.compacted {
		t.Fatalf("after first SortedEntries sorted=%v compacted=%v, want true/true", b.sorted, b.compacted)
	}

	second := b.SortedEntries()
	if len(second) != 1 {
		t.Fatalf("second len=%d want 1", len(second))
	}
	if &second[0] != &first[0] {
		t.Fatalf("second SortedEntries did not return the memoized compacted entry slice")
	}
	if !b.compacted {
		t.Fatalf("second SortedEntries invalidated compaction")
	}
}

func TestBatchSortedEntriesInvalidatesCompactionAfterMutation(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })

	if err := b.Set([]byte("b"), []byte("first-b")); err != nil {
		t.Fatalf("Set first b: %v", err)
	}
	if err := b.Set([]byte("a"), []byte("first-a")); err != nil {
		t.Fatalf("Set first a: %v", err)
	}
	entries := b.SortedEntries()
	if len(entries) != 2 {
		t.Fatalf("initial len=%d want 2", len(entries))
	}
	if !b.compacted {
		t.Fatalf("initial SortedEntries did not mark compacted")
	}

	if err := b.Set([]byte("a"), []byte("second-a")); err != nil {
		t.Fatalf("Set second a: %v", err)
	}
	if b.compacted {
		t.Fatalf("mutation after SortedEntries did not invalidate compaction")
	}

	entries = b.SortedEntries()
	if len(entries) != 2 {
		t.Fatalf("after mutation len=%d want 2", len(entries))
	}
	if gotKey, gotValue := string(entries[0].Key), string(entries[0].Value); gotKey != "a" || gotValue != "second-a" {
		t.Fatalf("entry[0]=%q/%q want a/second-a", gotKey, gotValue)
	}
	if gotKey, gotValue := string(entries[1].Key), string(entries[1].Value); gotKey != "b" || gotValue != "first-b" {
		t.Fatalf("entry[1]=%q/%q want b/first-b", gotKey, gotValue)
	}
	if !b.sorted || !b.compacted {
		t.Fatalf("after mutation SortedEntries sorted=%v compacted=%v, want true/true", b.sorted, b.compacted)
	}
}

func TestBatchAppendViewTrustedSortedUniquePreservesCompactedState(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })

	if err := b.AppendViewTrustedSortedUnique([]byte("a"), []byte("va")); err != nil {
		t.Fatalf("append a: %v", err)
	}
	if err := b.AppendViewTrustedSortedUnique([]byte("b"), []byte("vb")); err != nil {
		t.Fatalf("append b: %v", err)
	}
	if err := b.AppendDeleteViewTrustedSortedUnique([]byte("c")); err != nil {
		t.Fatalf("append delete c: %v", err)
	}
	if !b.sorted || !b.compacted {
		t.Fatalf("trusted appends sorted=%v compacted=%v, want true/true", b.sorted, b.compacted)
	}

	first := b.SortedEntries()
	if len(first) != 3 {
		t.Fatalf("len(first)=%d want 3", len(first))
	}
	if &first[0] != &b.entries[0] {
		t.Fatal("trusted sorted unique appends forced a SortedEntries compaction")
	}
	second := b.SortedEntries()
	if &second[0] != &first[0] {
		t.Fatal("second SortedEntries did not reuse trusted compacted slice")
	}
	if got := string(second[0].Key); got != "a" {
		t.Fatalf("entry[0] key=%q want a", got)
	}
	if second[2].Type != OpDelete || string(second[2].Key) != "c" {
		t.Fatalf("entry[2]=%v/%q want delete c", second[2].Type, second[2].Key)
	}
}

func TestBatchAppendTrustedSortedUniqueAcceptsEmptyKeys(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })

	if err := b.AppendViewTrustedSortedUnique([]byte{}, []byte("value")); err != nil {
		t.Fatalf("AppendViewTrustedSortedUnique empty key error=%v", err)
	}
	if err := b.AppendDeleteViewTrustedSortedUnique([]byte{}); err != nil {
		t.Fatalf("AppendDeleteViewTrustedSortedUnique empty key error=%v", err)
	}
}

func TestBatchAppendPointerViewTrustedSortedUniqueTracksTouchedSegment(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })

	ptr := page.ValuePtr{
		FileID: page.ValueLogFileID(7),
		Offset: 123,
		Length: 456,
	}
	if err := b.AppendPointerViewTrustedSortedUnique([]byte("a"), ptr); err != nil {
		t.Fatalf("append pointer: %v", err)
	}
	if !b.sorted || !b.compacted {
		t.Fatalf("trusted pointer append sorted=%v compacted=%v, want true/true", b.sorted, b.compacted)
	}
	if !b.HasValueLogPointers() {
		t.Fatal("HasValueLogPointers()=false, want true")
	}
	touched := b.TouchedValueLogSegments()
	if len(touched) != 1 || touched[0] != ptr.FileID {
		t.Fatalf("TouchedValueLogSegments()=%v want [%d]", touched, ptr.FileID)
	}
	entries := b.SortedEntries()
	if len(entries) != 1 || !entries[0].IsPtr || entries[0].ValuePtr != ptr {
		t.Fatalf("entries=%+v want pointer %+v", entries, ptr)
	}
}

func TestBatchRevisionFastHelpers(t *testing.T) {
	reader := newMapValueReader()
	b := New(reader, page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })

	ptr := reader.Add([]byte("large-value"))
	if err := b.SetViewWithRevision([]byte("a"), []byte("value-a"), 11); err != nil {
		t.Fatalf("SetViewWithRevision: %v", err)
	}
	if err := b.SetPointerViewWithRevision([]byte("b"), ptr, 12); err != nil {
		t.Fatalf("SetPointerViewWithRevision: %v", err)
	}
	if err := b.DeleteViewWithRevision([]byte("c"), 13); err != nil {
		t.Fatalf("DeleteViewWithRevision: %v", err)
	}

	entries := b.SortedEntries()
	if len(entries) != 3 {
		t.Fatalf("entries=%d want 3", len(entries))
	}
	if entries[0].Revision != 11 || entries[0].Type != OpPut || string(entries[0].Value) != "value-a" {
		t.Fatalf("entry[0]=%+v, want inline rev 11", entries[0])
	}
	if entries[1].Revision != 12 || !entries[1].IsPtr || entries[1].ValuePtr != ptr {
		t.Fatalf("entry[1]=%+v, want pointer rev 12", entries[1])
	}
	if entries[2].Revision != 13 || entries[2].Type != OpDelete {
		t.Fatalf("entry[2]=%+v, want delete rev 13", entries[2])
	}
}

func TestBatchSetOps_UsesSlabPointersForLargeValues(t *testing.T) {
	reader := newMapValueReader()
	b := New(reader, page.DefaultInlineThreshold)

	largeVal1 := bytes.Repeat([]byte("A"), page.DefaultInlineThreshold+10)
	largeVal2 := bytes.Repeat([]byte("B"), page.DefaultInlineThreshold+11)
	smallVal := []byte("small")

	ptr1 := reader.Add(largeVal1)
	ptr2 := reader.Add(largeVal2)
	ops := []Entry{
		{Type: OpPut, Key: []byte("k1"), ValuePtr: ptr1, IsPtr: true},
		{Type: OpPut, Key: []byte("k2"), Value: smallVal},
		{Type: OpPut, Key: []byte("k3"), ValuePtr: ptr2, IsPtr: true},
	}
	if err := b.SetOps(ops); err != nil {
		t.Fatalf("SetOps failed: %v", err)
	}

	got := b.Ops()
	if !got["k1"].IsPtr || !got["k3"].IsPtr {
		t.Fatalf("expected large values to be stored as pointers")
	}
	if got["k2"].IsPtr || !bytes.Equal(got["k2"].Value, smallVal) {
		t.Fatalf("expected small value to be stored inline")
	}

	read1, err := reader.Read(got["k1"].ValuePtr)
	if err != nil {
		t.Fatalf("Read k1 failed: %v", err)
	}
	if !bytes.Equal(read1, largeVal1) {
		t.Fatalf("k1 value mismatch")
	}

	read3, err := reader.Read(got["k3"].ValuePtr)
	if err != nil {
		t.Fatalf("Read k3 failed: %v", err)
	}
	if !bytes.Equal(read3, largeVal2) {
		t.Fatalf("k3 value mismatch")
	}
}

func TestHasValueLogPointers(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })

	if got := b.HasValueLogPointers(); got {
		t.Fatalf("empty batch: HasValueLogPointers() = %v, want false", got)
	}
	if err := b.Set([]byte("k-inline"), []byte("v")); err != nil {
		t.Fatalf("Set inline: %v", err)
	}
	if got := b.HasValueLogPointers(); got {
		t.Fatalf("inline-only batch: HasValueLogPointers() = %v, want false", got)
	}

	if err := b.SetPointer([]byte("k-vlog"), page.ValuePtr{
		FileID: page.ValueLogFileID(1),
		Offset: 42,
		Length: 7,
	}); err != nil {
		t.Fatalf("SetPointer value-log: %v", err)
	}
	if got := b.HasValueLogPointers(); !got {
		t.Fatalf("value-log pointer batch: HasValueLogPointers() = %v, want true", got)
	}
}

func TestTouchedValueLogSegments(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })

	if got := b.TouchedValueLogSegments(); len(got) != 0 {
		t.Fatalf("empty batch touched segments = %v, want []", got)
	}
	if err := b.Set([]byte("k-inline"), []byte("v")); err != nil {
		t.Fatalf("Set inline: %v", err)
	}
	if got := b.TouchedValueLogSegments(); len(got) != 0 {
		t.Fatalf("inline-only touched segments = %v, want []", got)
	}

	if err := b.SetPointer([]byte("k-a"), page.ValuePtr{
		FileID: page.ValueLogFileID(3),
		Offset: 10,
		Length: 2,
	}); err != nil {
		t.Fatalf("SetPointer k-a: %v", err)
	}
	if err := b.SetPointer([]byte("k-b"), page.ValuePtr{
		FileID: page.ValueLogFileID(1),
		Offset: 12,
		Length: 2,
	}); err != nil {
		t.Fatalf("SetPointer k-b: %v", err)
	}
	if err := b.SetPointer([]byte("k-c"), page.ValuePtr{
		FileID: page.ValueLogFileID(3),
		Offset: 14,
		Length: 2,
	}); err != nil {
		t.Fatalf("SetPointer k-c: %v", err)
	}

	got := b.TouchedValueLogSegments()
	want := []uint32{page.ValueLogFileID(1), page.ValueLogFileID(3)}
	if len(got) != len(want) {
		t.Fatalf("touched segments len=%d want=%d (got=%v)", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("touched segments[%d]=%d want=%d (all=%v)", i, got[i], want[i], got)
		}
	}

	b.Reset()
	if got := b.TouchedValueLogSegments(); len(got) != 0 {
		t.Fatalf("after Reset touched segments = %v, want []", got)
	}
}

func TestSetPointerViewNoTouch_SkipsTouchedSegmentTracking(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })

	if err := b.SetPointerViewNoTouch([]byte("k-a"), page.ValuePtr{
		FileID: page.ValueLogFileID(7),
		Offset: 10,
		Length: 3,
	}); err != nil {
		t.Fatalf("SetPointerViewNoTouch k-a: %v", err)
	}
	if err := b.SetPointerViewNoTouch([]byte("k-b"), page.ValuePtr{
		FileID: page.ValueLogFileID(9),
		Offset: 20,
		Length: 5,
	}); err != nil {
		t.Fatalf("SetPointerViewNoTouch k-b: %v", err)
	}
	if !b.HasValueLogPointers() {
		t.Fatalf("HasValueLogPointers()=false, want true")
	}
	if got := b.TouchedValueLogSegments(); len(got) != 0 {
		t.Fatalf("TouchedValueLogSegments()=%v, want []", got)
	}
}

func TestNoteTouchedValueLogFileID(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })

	b.NoteTouchedValueLogFileID(123) // non-value-log ID: ignored
	if got := b.TouchedValueLogSegments(); len(got) != 0 {
		t.Fatalf("TouchedValueLogSegments()=%v, want []", got)
	}

	b.NoteTouchedValueLogFileID(page.ValueLogFileID(4))
	b.NoteTouchedValueLogFileID(page.ValueLogFileID(2))
	b.NoteTouchedValueLogFileID(page.ValueLogFileID(4)) // duplicate
	got := b.TouchedValueLogSegments()
	want := []uint32{page.ValueLogFileID(2), page.ValueLogFileID(4)}
	if len(got) != len(want) {
		t.Fatalf("len(TouchedValueLogSegments())=%d want=%d (got=%v)", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("TouchedValueLogSegments()[%d]=%d want=%d (all=%v)", i, got[i], want[i], got)
		}
	}
	if !b.HasValueLogPointers() {
		t.Fatalf("HasValueLogPointers()=false, want true")
	}
}

func TestAppendPointerViewNoTouchTrustedSorted(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	t.Cleanup(func() { _ = b.Close() })

	b.AppendPointerViewNoTouchTrustedSorted([]byte("a"), page.ValuePtr{
		FileID: page.ValueLogFileID(3),
		Offset: 10,
		Length: 2,
	})
	b.AppendPointerViewNoTouchTrustedSorted([]byte("b"), page.ValuePtr{
		FileID: page.ValueLogFileID(4),
		Offset: 20,
		Length: 2,
	})

	if !b.HasValueLogPointers() {
		t.Fatalf("HasValueLogPointers()=false, want true")
	}
	if got := b.TouchedValueLogSegments(); len(got) != 0 {
		t.Fatalf("TouchedValueLogSegments()=%v, want []", got)
	}

	entries := b.SortedEntries()
	if len(entries) != 2 {
		t.Fatalf("len(SortedEntries())=%d want=2", len(entries))
	}
	if string(entries[0].Key) != "a" || string(entries[1].Key) != "b" {
		t.Fatalf("unexpected key order: %q, %q", entries[0].Key, entries[1].Key)
	}
	if entries[0].ValuePtr.FileID != page.ValueLogFileID(3) || entries[1].ValuePtr.FileID != page.ValueLogFileID(4) {
		t.Fatalf("unexpected pointer file IDs: %d, %d", entries[0].ValuePtr.FileID, entries[1].ValuePtr.FileID)
	}
}

func TestBatchPromoteEntryToPointerTrusted(t *testing.T) {
	b := NewBoundedRetainingLargeEntries(nil, int(^uint(0)>>1), 4)
	t.Cleanup(func() { _ = b.Close() })

	largeVal := bytes.Repeat([]byte("v"), 1024)
	if err := b.AppendViewTrustedSortedUniqueWithRevision([]byte("k1"), []byte("inline"), 11); err != nil {
		t.Fatalf("Append k1: %v", err)
	}
	if err := b.AppendViewTrustedSortedUniqueWithRevision([]byte("k2"), largeVal, 22); err != nil {
		t.Fatalf("Append k2: %v", err)
	}
	if err := b.AppendDeleteViewTrustedSortedUniqueWithRevision([]byte("k3"), 33); err != nil {
		t.Fatalf("Append k3: %v", err)
	}

	ptr := page.ValuePtr{FileID: page.ValueLogFileID(5), Offset: 128, Length: uint32(len(largeVal))}
	b.PromoteEntryToPointerTrusted(1, ptr)

	if !b.HasValueLogPointers() {
		t.Fatalf("HasValueLogPointers()=false, want true")
	}
	wantSize := len("k1") + len("inline") + len("k2") + len("k3")
	if got := b.ByteSize(); got != wantSize {
		t.Fatalf("ByteSize()=%d, want %d", got, wantSize)
	}

	entries := b.OrderedEntries()
	if len(entries) != 3 {
		t.Fatalf("len(OrderedEntries())=%d, want 3", len(entries))
	}
	if entries[0].IsPtr || string(entries[0].Value) != "inline" || entries[0].Revision != 11 {
		t.Fatalf("entry[0]=%+v, want inline rev=11", entries[0])
	}
	if !entries[1].IsPtr || entries[1].Value != nil || entries[1].ValuePtr != ptr || entries[1].Revision != 22 {
		t.Fatalf("entry[1]=%+v, want ptr=%+v rev=22", entries[1], ptr)
	}
	if entries[2].Type != OpDelete || entries[2].IsPtr || entries[2].Revision != 33 {
		t.Fatalf("entry[2]=%+v, want delete rev=33", entries[2])
	}
}

func TestBatchSetOpsFastPathSortedUniqueAndMixed(t *testing.T) {
	ptr1 := page.ValuePtr{FileID: page.ValueLogFileID(7), Offset: 64, Length: 32}
	ptr2 := page.ValuePtr{FileID: page.ValueLogFileID(9), Offset: 128, Length: 48}

	t.Run("strictly_sorted_unique_stays_compacted", func(t *testing.T) {
		b := New(nil, 64)
		t.Cleanup(func() { _ = b.Close() })
		ops := []Entry{
			{Type: OpPut, Key: []byte("a/001"), Value: []byte("v1"), Revision: 1},
			{Type: OpDelete, Key: []byte("b/002"), Revision: 2},
			{Type: OpPut, Key: []byte("c/003"), ValuePtr: ptr1, IsPtr: true, Revision: 3},
			{Type: OpPut, Key: []byte("d/004"), Value: []byte("v4"), Revision: 4},
		}
		if err := b.SetOps(ops); err != nil {
			t.Fatalf("SetOps: %v", err)
		}
		if !b.sorted || !b.compacted {
			t.Fatalf("expected sorted=true compacted=true, got sorted=%v compacted=%v", b.sorted, b.compacted)
		}
		if !b.HasValueLogPointers() {
			t.Fatalf("expected HasValueLogPointers=true")
		}
		if segs := b.TouchedValueLogSegments(); len(segs) != 1 || segs[0] != ptr1.FileID {
			t.Fatalf("TouchedValueLogSegments=%v want [%d]", segs, ptr1.FileID)
		}
		got := b.SortedEntries()
		if len(got) != len(ops) {
			t.Fatalf("len(SortedEntries)=%d want %d", len(got), len(ops))
		}
		for i := range ops {
			if got[i].Type != ops[i].Type || !bytes.Equal(got[i].Key, ops[i].Key) ||
				!bytes.Equal(got[i].Value, ops[i].Value) || got[i].IsPtr != ops[i].IsPtr ||
				got[i].ValuePtr != ops[i].ValuePtr || got[i].Revision != ops[i].Revision {
				t.Fatalf("entry[%d]=%+v want %+v", i, got[i], ops[i])
			}
		}
		// Second strictly greater batch keeps sorted && compacted.
		ops2 := []Entry{
			{Type: OpPut, Key: []byte("e/005"), ValuePtr: ptr2, IsPtr: true, Revision: 5},
		}
		if err := b.SetOps(ops2); err != nil {
			t.Fatalf("SetOps 2: %v", err)
		}
		if !b.sorted || !b.compacted {
			t.Fatalf("after 2nd strictly greater SetOps: sorted=%v compacted=%v", b.sorted, b.compacted)
		}
		if segs := b.TouchedValueLogSegments(); len(segs) != 2 || segs[0] != ptr1.FileID || segs[1] != ptr2.FileID {
			t.Fatalf("TouchedValueLogSegments=%v want [%d %d]", segs, ptr1.FileID, ptr2.FileID)
		}
	})

	t.Run("duplicate_and_out_of_order_resolution", func(t *testing.T) {
		b := New(nil, 64)
		t.Cleanup(func() { _ = b.Close() })
		ops := []Entry{
			{Type: OpPut, Key: []byte("k1"), Value: []byte("old")},
			{Type: OpPut, Key: []byte("k1"), Value: []byte("new")},
			{Type: OpPut, Key: []byte("k2"), Value: []byte("v2")},
		}
		if err := b.SetOps(ops); err != nil {
			t.Fatalf("SetOps dup: %v", err)
		}
		if !b.sorted || b.compacted {
			t.Fatalf("expected sorted=true compacted=false for sorted duplicates, got sorted=%v compacted=%v", b.sorted, b.compacted)
		}
		got := b.SortedEntries()
		if len(got) != 2 || string(got[0].Key) != "k1" || string(got[0].Value) != "new" || string(got[1].Key) != "k2" {
			t.Fatalf("unexpected compacted entries: %+v", got)
		}
		// Append out-of-order key.
		if err := b.SetOps([]Entry{{Type: OpPut, Key: []byte("k0"), Value: []byte("v0")}}); err != nil {
			t.Fatalf("SetOps out-of-order: %v", err)
		}
		if b.sorted || b.compacted {
			t.Fatalf("expected sorted=false compacted=false, got sorted=%v compacted=%v", b.sorted, b.compacted)
		}
		got = b.SortedEntries()
		if len(got) != 3 || string(got[0].Key) != "k0" || string(got[1].Key) != "k1" || string(got[2].Key) != "k2" {
			t.Fatalf("unexpected sorted entries: %+v", got)
		}
	})

	t.Run("nil_key_value_normalized_without_mutating_caller", func(t *testing.T) {
		b := New(nil, 64)
		t.Cleanup(func() { _ = b.Close() })
		ops := []Entry{
			{Type: OpPut, Key: nil, Value: nil},
			{Type: OpPut, Key: []byte("a"), Value: nil},
		}
		if err := b.SetOps(ops); err != nil {
			t.Fatalf("SetOps nil: %v", err)
		}
		if ops[0].Key != nil || ops[0].Value != nil || ops[1].Value != nil {
			t.Fatalf("SetOps mutated caller ops slice: %+v", ops)
		}
		got := b.SortedEntries()
		if len(got) != 2 || got[0].Key == nil || len(got[0].Key) != 0 || got[0].Value == nil || len(got[0].Value) != 0 {
			t.Fatalf("expected non-nil empty slices, got %+v", got)
		}
	})

	t.Run("validation_errors_are_atomic", func(t *testing.T) {
		b := New(nil, 4)
		t.Cleanup(func() { _ = b.Close() })
		if err := b.SetView([]byte("a"), []byte("ok")); err != nil {
			t.Fatalf("SetView: %v", err)
		}
		err := b.SetOps([]Entry{
			{Type: OpPut, Key: []byte("b"), Value: []byte("ok")},
			{Type: OpPut, Key: []byte("c"), Value: []byte("too-large")},
		})
		if !errors.Is(err, ErrValueTooLarge) {
			t.Fatalf("got err=%v want ErrValueTooLarge", err)
		}
		if b.Len() != 1 {
			t.Fatalf("batch mutated on ErrValueTooLarge: len=%d want 1", b.Len())
		}
		err = b.SetOps([]Entry{
			{Type: OpPut, Key: []byte("b"), Value: []byte("ok")},
			{Type: OpPut, Key: []byte("c"), ValuePtr: page.ValuePtr{FileID: 0}, IsPtr: true},
		})
		if err == nil {
			t.Fatalf("expected invalid pointer error")
		}
		if b.Len() != 1 {
			t.Fatalf("batch mutated on invalid pointer error: len=%d want 1", b.Len())
		}
	})

	t.Run("mixed_delete_range_preserves_behavior", func(t *testing.T) {
		b := New(nil, 64)
		t.Cleanup(func() { _ = b.Close() })
		ops := []Entry{
			{Type: OpPut, Key: []byte("a"), Value: []byte("1")},
			{Type: OpDeleteRange, Key: []byte("z"), Value: []byte("a")}, // noop
			{Type: OpDeleteRange, Key: []byte("a"), Value: []byte("c")},
			{Type: OpPut, Key: []byte("b"), Value: []byte("2")},
		}
		if err := b.SetOps(ops); err != nil {
			t.Fatalf("SetOps mixed: %v", err)
		}
		if !b.HasDeleteRanges() {
			t.Fatalf("expected HasDeleteRanges=true")
		}
		points, ranges := b.ApplyPlan()
		if len(points) != 1 || string(points[0].Key) != "b" || len(ranges) != 1 {
			t.Fatalf("unexpected ApplyPlan: points=%+v ranges=%+v", points, ranges)
		}
	})
}

func BenchmarkBatchSetOpsSortedUnique(b *testing.B) {
	const n = 16384
	ops := make([]Entry, n)
	val := bytes.Repeat([]byte("v"), 64)
	for i := range ops {
		ops[i] = Entry{
			Type:  OpPut,
			Key:   []byte(fmt.Sprintf("tenant/001/entity/%012d/payload", i)),
			Value: val,
		}
	}
	batchObj := New(nil, page.DefaultInlineThreshold)
	defer func() { _ = batchObj.Close() }()
	batchObj.Reserve(n)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batchObj.Reset()
		if err := batchObj.SetOps(ops); err != nil {
			b.Fatal(err)
		}
		got := batchObj.SortedEntries()
		if len(got) != n {
			b.Fatalf("len=%d want %d", len(got), n)
		}
	}
}
