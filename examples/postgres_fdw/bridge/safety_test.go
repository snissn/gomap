//go:build postgres_fdw && cgo

package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	td "github.com/snissn/gomap/TreeDB"
)

type mockReaderMode int

const (
	mockAlias mockReaderMode = iota
	mockFreshExact
	mockFreshOversized
	mockShortChunk
	mockMissingChunk
)

type mockChunkReader struct {
	data map[string][]byte
	mode mockReaderMode
	gets int
}

func (m *mockChunkReader) GetAppend(k, dst []byte) ([]byte, error) {
	m.gets++
	if m.mode == mockMissingChunk {
		return nil, td.ErrKeyNotFound
	}
	v, ok := m.data[string(k)]
	if !ok {
		return nil, td.ErrKeyNotFound
	}
	switch m.mode {
	case mockAlias:
		return append(dst, v...), nil
	case mockFreshExact:
		out := make([]byte, len(v))
		copy(out, v)
		return out, nil
	case mockFreshOversized:
		out := make([]byte, len(v), len(v)+128)
		copy(out, v)
		return out, nil
	case mockShortChunk:
		if len(v) > 0 {
			return append([]byte(nil), v[:len(v)-1]...), nil
		}
		return []byte{0}, nil
	default:
		return nil, errors.New("unknown mock mode")
	}
}

func (m *mockChunkReader) Iterator(start, end []byte) (td.Iterator, error) {
	return nil, errors.New("not implemented")
}

func (m *mockChunkReader) ReverseIterator(start, end []byte) (td.Iterator, error) {
	return nil, errors.New("not implemented")
}

func deterministicPayload(seed byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte((int(seed)*31 + i*17 + 13) & 0xff)
	}
	return out
}

func TestCopyOut_NonAliasingGetAppend(t *testing.T) {
	const rid = int64(42)
	const bucket = int64(7)

	// Build a multi-chunk payload (exceeds firstBytes and spans multiple chunks).
	wantLen := firstBytes + inlineValue + 137
	want := deterministicPayload(3, wantLen)

	tbl := memoryTable{}
	if err := writeData(tbl, rid, bucket, want, 0); err != nil {
		t.Fatalf("writeData: %v", err)
	}
	r, err := parseRow(tbl[string(key(primary, rid))])
	if err != nil {
		t.Fatalf("parseRow: %v", err)
	}

	for _, tc := range []struct {
		name string
		mode mockReaderMode
	}{
		{name: "aliasing_fast_path", mode: mockAlias},
		{name: "exact_fit_non_aliasing", mode: mockFreshExact},
		{name: "oversized_realloc_non_aliasing", mode: mockFreshOversized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &mockChunkReader{data: tbl, mode: tc.mode}
			// Pre-fill dst with sentinel bytes so silent copy omissions are immediately obvious.
			dst := bytes.Repeat([]byte{0xCC}, wantLen)
			gotN, err := callCopyOut(src, rid, r, dst)
			if err != nil {
				t.Fatalf("copyOut error: %v", err)
			}
			if gotN != wantLen {
				t.Fatalf("copyOut len = %d, want %d", gotN, wantLen)
			}
			if !bytes.Equal(dst, want) {
				idx := 0
				for idx < len(want) && dst[idx] == want[idx] {
					idx++
				}
				t.Fatalf("copyOut mismatch at byte %d: got 0x%02x want 0x%02x (non-aliasing GetAppend silently lost overflow bytes)",
					idx, dst[idx], want[idx])
			}
		})
	}

	t.Run("zero_length_payload", func(t *testing.T) {
		z := rowShape{bucket: bucket, n: 0, first: nil}
		src := &mockChunkReader{data: tbl, mode: mockFreshExact}
		gotN, err := callCopyOut(src, rid, z, nil)
		if err != nil || gotN != 0 {
			t.Fatalf("zero payload with nil dst: n=%d err=%v", gotN, err)
		}
		gotN, err = callCopyOut(src, rid, z, make([]byte, 8))
		if err != nil || gotN != 0 {
			t.Fatalf("zero payload with non-nil dst: n=%d err=%v", gotN, err)
		}
	})

	t.Run("short_cap_reports_needed_without_clobbering", func(t *testing.T) {
		src := &mockChunkReader{data: tbl, mode: mockFreshExact}
		dst := bytes.Repeat([]byte{0xAA}, wantLen-1)
		gotN, err := callCopyOut(src, rid, r, dst)
		if err != nil {
			t.Fatalf("short cap returned error: %v", err)
		}
		if gotN != wantLen {
			t.Fatalf("short cap reported %d, want %d", gotN, wantLen)
		}
		if !bytes.Equal(dst, bytes.Repeat([]byte{0xAA}, wantLen-1)) {
			t.Fatalf("short cap modified destination buffer")
		}
	})

	t.Run("short_and_missing_chunks_rejected", func(t *testing.T) {
		for _, mode := range []mockReaderMode{mockShortChunk, mockMissingChunk} {
			src := &mockChunkReader{data: tbl, mode: mode}
			dst := make([]byte, wantLen)
			if _, err := callCopyOut(src, rid, r, dst); err == nil {
				t.Fatalf("mode %d: expected error on corrupt/missing chunk, got nil", mode)
			}
		}
	})
}

func resetBridgeGlobal(t *testing.T) {
	t.Helper()
	if err := callFdwEnd(false, false); err != nil {
		t.Fatalf("cleanup fdw_end: %v", err)
	}
}

func TestInlineThresholdAndOverflowBoundaries_RealTreeDB(t *testing.T) {
	defer resetBridgeGlobal(t)
	dir := t.TempDir()

	sizes := []int{
		0, 1,
		firstBytes - 1, firstBytes, firstBytes + 1,
		inlineValue - 1, inlineValue, inlineValue + 1,
		4096, 65536, 1 << 20,
		4096, firstBytes, 0, firstBytes + 1, 4096,
	}

	for step, sz := range sizes {
		want := deterministicPayload(byte(step+1), sz)
		bucket := int64(100 + step)

		if locked, err := callFdwOpen(dir, true); err != nil || locked {
			t.Fatalf("step %d (size=%d) open write: locked=%v err=%v", step, sz, locked, err)
		}
		op := 2
		if step == 0 {
			op = 1
		}
		if dup, err := callFdwMutate(op, 1, bucket, want); err != nil || dup {
			t.Fatalf("step %d (size=%d) mutate op=%d: dup=%v err=%v", step, sz, op, dup, err)
		}
		if err := callFdwEnd(true, false); err != nil {
			t.Fatalf("step %d (size=%d) commit+close: %v", step, sz, err)
		}

		if locked, err := callFdwOpen(dir, false); err != nil || locked {
			t.Fatalf("step %d (size=%d) reopen read: locked=%v err=%v", step, sz, locked, err)
		}
		dst := make([]byte, sz)
		present, gotBucket, gotLen, err := callFdwPoint(1, true, dst)
		if err != nil || !present || gotBucket != bucket || gotLen != sz {
			t.Fatalf("step %d (size=%d) point read: present=%v bucket=%d len=%d err=%v",
				step, sz, present, gotBucket, gotLen, err)
		}
		if !bytes.Equal(dst, want) {
			t.Fatalf("step %d (size=%d) payload mismatch after reopen", step, sz)
		}
		if err := callFdwEnd(false, false); err != nil {
			t.Fatalf("step %d (size=%d) close read: %v", step, sz, err)
		}
	}

	// Stress 270 close+reopen write handoffs at 4 KiB (> 256 COW resource limit)
	// to prove zero ErrNodeFull and zero value-log segment exhaustion.
	const handoffs = 270
	want4K := deterministicPayload(99, 4096)
	for i := 0; i < handoffs; i++ {
		binary.BigEndian.PutUint32(want4K[0:4], uint32(i))
		if locked, err := callFdwOpen(dir, true); err != nil || locked {
			t.Fatalf("handoff %d open: locked=%v err=%v", i, locked, err)
		}
		op := 1
		if i > 0 {
			op = 2
		}
		if dup, err := callFdwMutate(op, 2, int64(i%17), want4K); err != nil || dup {
			t.Fatalf("handoff %d mutate: dup=%v err=%v", i, dup, err)
		}
		if err := callFdwEnd(true, false); err != nil {
			t.Fatalf("handoff %d commit+close: %v", i, err)
		}
	}
	if locked, err := callFdwOpen(dir, false); err != nil || locked {
		t.Fatalf("post-handoff reopen: locked=%v err=%v", locked, err)
	}
	dst := make([]byte, 4096)
	present, gotBucket, gotLen, err := callFdwPoint(2, true, dst)
	if err != nil || !present || gotBucket != int64((handoffs-1)%17) || gotLen != 4096 || !bytes.Equal(dst, want4K) {
		t.Fatalf("post-handoff verify failed: present=%v bucket=%d len=%d err=%v", present, gotBucket, gotLen, err)
	}
	if err := callFdwEnd(false, false); err != nil {
		t.Fatalf("post-handoff close: %v", err)
	}
}

func TestCoveringSecondaryScan_CommittedAndStaged(t *testing.T) {
	defer resetBridgeGlobal(t)
	dir := t.TempDir()

	if locked, err := callFdwOpen(dir, true); err != nil || locked {
		t.Fatalf("open write: locked=%v err=%v", locked, err)
	}
	for id := int64(1); id <= 20; id++ {
		sz := 128
		if id%3 == 0 {
			sz = 4096
		}
		if dup, err := callFdwMutate(1, id, id%4, deterministicPayload(byte(id), sz)); err != nil || dup {
			t.Fatalf("seed id=%d: dup=%v err=%v", id, dup, err)
		}
	}
	if err := callFdwEnd(true, true); err != nil {
		t.Fatalf("commit retain: %v", err)
	}

	collectSecondary := func(committed, reverse bool, bucket int64, secID bool, idLo, idHi int64) [][2]int64 {
		t.Helper()
		cur, err := callFdwScanOpen(secondary, reverse, committed, bucket, bucket, secID, idLo, idHi)
		if err != nil {
			t.Fatalf("scan_open: %v", err)
		}
		defer callFdwScanClose(cur)
		buf := newScanBatchBuf(32, 0)
		var out [][2]int64
		for {
			cnt, need, err := buf.next(cur, false, 32)
			if err != nil || need != 0 {
				t.Fatalf("next_batch(fetchPayload=false): cnt=%d need=%d err=%v", cnt, need, err)
			}
			if cnt == 0 {
				break
			}
			for i := 0; i < cnt; i++ {
				id, bkt, _, _ := buf.rowAt(i)
				out = append(out, [2]int64{id, bkt})
			}
		}
		return out
	}

	got := collectSecondary(true, false, 1, false, 0, 0)
	want := [][2]int64{{1, 1}, {5, 1}, {9, 1}, {13, 1}, {17, 1}}
	if len(got) != len(want) {
		t.Fatalf("committed bucket=1 len=%d want=%d (%v)", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("committed bucket=1[%d] = %v want %v", i, got[i], want[i])
		}
	}

	gotRev := collectSecondary(true, true, 1, true, 5, 13)
	wantRev := [][2]int64{{13, 1}, {9, 1}, {5, 1}}
	if len(gotRev) != len(wantRev) {
		t.Fatalf("reverse composite bucket=1 len=%d want=%d (%v)", len(gotRev), len(wantRev), gotRev)
	}
	for i := range wantRev {
		if gotRev[i] != wantRev[i] {
			t.Fatalf("reverse composite[%d] = %v want %v", i, gotRev[i], wantRev[i])
		}
	}

	if err := callFdwBeginWrite(); err != nil {
		t.Fatalf("begin_write: %v", err)
	}
	if dup, err := callFdwMutate(2, 5, 2, deterministicPayload(55, 128)); err != nil || dup {
		t.Fatalf("staged update id=5: dup=%v err=%v", dup, err)
	}
	if dup, err := callFdwMutate(3, 9, 0, nil); err != nil || dup {
		t.Fatalf("staged delete id=9: dup=%v err=%v", dup, err)
	}
	if dup, err := callFdwMutate(2, 2, 1, deterministicPayload(22, 4096)); err != nil || dup {
		t.Fatalf("staged update id=2: dup=%v err=%v", dup, err)
	}

	gotStaged := collectSecondary(false, false, 1, false, 0, 0)
	wantStaged := [][2]int64{{1, 1}, {2, 1}, {13, 1}, {17, 1}}
	if len(gotStaged) != len(wantStaged) {
		t.Fatalf("staged bucket=1 len=%d want=%d (%v)", len(gotStaged), len(wantStaged), gotStaged)
	}
	for i := range wantStaged {
		if gotStaged[i] != wantStaged[i] {
			t.Fatalf("staged bucket=1[%d] = %v want %v", i, gotStaged[i], wantStaged[i])
		}
	}

	gotStillCommitted := collectSecondary(true, false, 1, false, 0, 0)
	if len(gotStillCommitted) != len(want) {
		t.Fatalf("committed view during staged tx changed: %v", gotStillCommitted)
	}

	if err := callFdwEnd(false, true); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	gotAfterRollback := collectSecondary(true, false, 1, false, 0, 0)
	if len(gotAfterRollback) != len(want) {
		t.Fatalf("after rollback bucket=1: %v", gotAfterRollback)
	}
}

type countingReader struct {
	inner reader
	gets  int
}

func (c *countingReader) GetAppend(k, dst []byte) ([]byte, error) {
	c.gets++
	return c.inner.GetAppend(k, dst)
}

func (c *countingReader) Iterator(start, end []byte) (td.Iterator, error) {
	return c.inner.Iterator(start, end)
}

func (c *countingReader) ReverseIterator(start, end []byte) (td.Iterator, error) {
	return c.inner.ReverseIterator(start, end)
}

func TestCoveringSecondaryScan_SkipsPrimaryLookup(t *testing.T) {
	defer resetBridgeGlobal(t)
	dir := t.TempDir()

	if locked, err := callFdwOpen(dir, true); err != nil || locked {
		t.Fatalf("open write: locked=%v err=%v", locked, err)
	}
	for id := int64(1); id <= 20; id++ {
		if dup, err := callFdwMutate(1, id, id%4, deterministicPayload(byte(id), 4096)); err != nil || dup {
			t.Fatalf("seed id=%d: dup=%v err=%v", id, dup, err)
		}
	}
	if err := callFdwEnd(true, true); err != nil {
		t.Fatalf("commit retain: %v", err)
	}

	cur, err := callFdwScanOpen(secondary, false, true, 1, 1, false, 0, 0)
	if err != nil {
		t.Fatalf("scan_open: %v", err)
	}
	defer callFdwScanClose(cur)

	// Wrap the active scan source with a countingReader to verify zero primary GetAppend calls.
	s := lookupScanForTest(cur)
	if s == nil {
		t.Fatalf("scan handle %d not found", cur)
	}
	cr := &countingReader{inner: s.src}
	s.src = cr

	buf := newScanBatchBuf(32, 0)
	cnt, need, err := buf.next(cur, false, 32)
	if err != nil || need != 0 || cnt != 5 {
		t.Fatalf("next_batch(fetchPayload=false): cnt=%d need=%d err=%v", cnt, need, err)
	}
	wantIDs := []int64{1, 5, 9, 13, 17}
	for i, wantID := range wantIDs {
		gotID, gotBucket, _, _ := buf.rowAt(i)
		if gotID != wantID || gotBucket != 1 {
			t.Fatalf("row %d = (%d,%d), want (%d,1)", i, gotID, gotBucket, wantID)
		}
	}
	if cr.gets != 0 {
		t.Fatalf("covering secondary scan (fetchPayload=false) made %d primary GetAppend calls, want 0", cr.gets)
	}
}

func TestScanPoolOverflowAndReuse(t *testing.T) {
	defer resetBridgeGlobal(t)
	dir := t.TempDir()

	if locked, err := callFdwOpen(dir, true); err != nil || locked {
		t.Fatalf("open write: locked=%v err=%v", locked, err)
	}
	for id := int64(1); id <= 32; id++ {
		if dup, err := callFdwMutate(1, id, id%4, deterministicPayload(byte(id), 64)); err != nil || dup {
			t.Fatalf("seed id=%d: dup=%v err=%v", id, dup, err)
		}
	}
	if err := callFdwEnd(true, true); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// Open > scanPoolSize concurrent cursors to exercise both pooled slots and extraScans fallback.
	const total = scanPoolSize + 6
	cursors := make([]uint64, total)
	for i := 0; i < total; i++ {
		cur, err := callFdwScanOpen(primary, false, true, int64(i+1), int64(i+2), false, 0, 0)
		if err != nil {
			t.Fatalf("scan_open %d: %v", i, err)
		}
		cursors[i] = cur
	}
	buf := newScanBatchBuf(8, 4096)
	for i, cur := range cursors {
		cnt, need, eof, err := buf.nextWithEOF(cur, true, 8)
		if err != nil || need != 0 || cnt != 2 || !eof {
			t.Fatalf("cursor %d: cnt=%d need=%d eof=%v err=%v", i, cnt, need, eof, err)
		}
		id0, _, _, _ := buf.rowAt(0)
		id1, _, _, _ := buf.rowAt(1)
		if id0 != int64(i+1) || id1 != int64(i+2) {
			t.Fatalf("cursor %d ids=(%d,%d), want (%d,%d)", i, id0, id1, i+1, i+2)
		}
	}
	for _, cur := range cursors {
		callFdwScanClose(cur)
	}
	if scanPoolMask != 0 || len(extraScans) != 0 {
		t.Fatalf("scan pool leaked: mask=0x%x extra=%d", scanPoolMask, len(extraScans))
	}
}

func TestFdwNoop_OverwritesAllBytes(t *testing.T) {
	id := int64(0x1122334455667788)
	sizes := []int{0, 1, 7, 8, 128, 4096, 65536}
	callFdwNoop(id, nil)

	for _, n := range sizes {
		runWithSentinel := func(sentinel byte) []byte {
			const guard = 8
			buf := make([]byte, n+2*guard)
			for i := range buf {
				buf[i] = sentinel
			}
			dst := buf[guard : guard+n]
			callFdwNoop(id, dst)
			for i := 0; i < guard; i++ {
				if buf[i] != sentinel || buf[guard+n+i] != sentinel {
					t.Fatalf("n=%d sentinel=0x%02x: guard byte corrupted at offset %d", n, sentinel, i)
				}
			}
			out := make([]byte, n)
			copy(out, dst)
			return out
		}

		gotCC := runWithSentinel(0xCC)
		got55 := runWithSentinel(0x55)
		if !bytes.Equal(gotCC, got55) {
			t.Fatalf("n=%d: fdw_noop left uninitialized sentinel bytes (0xCC != 0x55)", n)
		}
		if n >= 8 {
			if got := binary.BigEndian.Uint64(gotCC[:8]); got != uint64(id) {
				t.Fatalf("n=%d: id stamp = 0x%x, want 0x%x", n, got, uint64(id))
			}
		} else if n >= 1 {
			if gotCC[0] != byte(id) {
				t.Fatalf("n=%d: dst[0] = 0x%02x, want 0x%02x", n, gotCC[0], byte(id))
			}
		}
	}
}

func TestAssignScanHandle_59BitWrap(t *testing.T) {
	defer resetBridgeGlobal(t)
	seq = (uint64(1) << 59) - 1
	s := &scan{inUse: true}
	h := assignScanHandle(s)
	defer releaseScan(s)
	if h == 0 {
		t.Fatalf("assignScanHandle wrapped to zero handle at 59-bit boundary")
	}
	if lookupScan(h) != s {
		t.Fatalf("lookupScan(0x%x) did not return unpooled scan", h)
	}
}
