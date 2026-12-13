package zipper

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/tree"
)

type serialBatchSpyStore struct {
	mu                sync.Mutex
	pages             map[page.LeafLogPtr][]byte
	next              uint64
	singleCalls       int
	batchLens         []int
	totalPages        int
	failAfterCalls    int
	failErr           error
	readFailAfter     int
	readCalls         int
	readErr           error
	preparedBatchLens []int
}

func newSerialBatchSpyStore() *serialBatchSpyStore {
	return &serialBatchSpyStore{
		pages: make(map[page.LeafLogPtr][]byte),
		next:  4,
	}
}

func (s *serialBatchSpyStore) resetStats() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.singleCalls = 0
	s.batchLens = nil
	s.totalPages = 0
	s.preparedBatchLens = nil
	s.readCalls = 0
}

func (s *serialBatchSpyStore) totalAppendCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.singleCalls + len(s.batchLens) + len(s.preparedBatchLens)
}

func (s *serialBatchSpyStore) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil && (s.singleCalls+len(s.batchLens)+len(s.preparedBatchLens)) >= s.failAfterCalls {
		return page.LeafLogPtr{}, s.failErr
	}
	s.singleCalls++
	s.totalPages++
	ptr := page.LeafLogPtr{FileID: 1, Offset: s.next, RecordLengthHint: page.PageSize}
	s.next += page.PageSize + 32
	s.pages[ptr] = append([]byte(nil), leafPage...)
	return ptr, nil
}

func (s *serialBatchSpyStore) AppendLeafPages(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil && (s.singleCalls+len(s.batchLens)+len(s.preparedBatchLens)) >= s.failAfterCalls {
		return nil, s.failErr
	}
	s.batchLens = append(s.batchLens, len(leafPages))
	s.totalPages += len(leafPages)
	offset := s.next
	s.next += uint64(len(leafPages))*page.PageSize + 32
	ptrs := make([]page.LeafLogPtr, len(leafPages))
	for i, lp := range leafPages {
		ptr := page.LeafLogPtr{
			FileID:           1,
			Offset:           offset,
			RecordLengthHint: page.ValuePtrMarkGrouped(page.PageSize, uint8(i)),
			SubIndex:         uint16(i),
		}
		ptrs[i] = ptr
		s.pages[ptr] = append([]byte(nil), lp...)
	}
	return ptrs, nil
}

func (s *serialBatchSpyStore) Read(ptr page.ValuePtr) ([]byte, error) {
	return s.ReadUnsafe(ptr)
}

func (s *serialBatchSpyStore) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	leafPtr, err := page.LeafLogPtrFromValuePtr(ptr)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readCalls++
	if s.readErr != nil && s.readCalls > s.readFailAfter {
		return nil, s.readErr
	}
	data, ok := s.pages[leafPtr]
	if !ok {
		return nil, io.EOF
	}
	return data, nil
}

type serialSingleOnlyLeafStore struct {
	inner *serialBatchSpyStore
}

func (s *serialSingleOnlyLeafStore) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	return s.inner.AppendLeafPage(leafPage)
}

func (s *serialSingleOnlyLeafStore) Read(ptr page.ValuePtr) ([]byte, error) {
	return s.inner.Read(ptr)
}

func (s *serialSingleOnlyLeafStore) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	return s.inner.ReadUnsafe(ptr)
}

type serialPreparedChildRefSpyStore struct {
	*serialBatchSpyStore
}

func (s *serialPreparedChildRefSpyStore) PreparedLeafPageBatchAppends() bool { return true }

func (s *serialPreparedChildRefSpyStore) AppendPreparedLeafPageChildRefs(leafPages [][]byte, preparedPayloads [][]byte, refs []page.ChildRef) ([]page.ChildRef, error) {
	if len(leafPages) != len(preparedPayloads) {
		return nil, fmt.Errorf("prepared payload count %d != leaf count %d", len(preparedPayloads), len(leafPages))
	}
	for i := range leafPages {
		if len(leafPages[i]) != page.PageSize {
			return nil, fmt.Errorf("leaf page %d len=%d", i, len(leafPages[i]))
		}
		wantPayload, _, err := valuelog.MaybeCompactLeafLogPayload(leafPages[i])
		if err != nil {
			return nil, fmt.Errorf("compact leaf payload %d: %w", i, err)
		}
		if !bytes.Equal(preparedPayloads[i], wantPayload) {
			return nil, fmt.Errorf("prepared payload %d mismatch", i)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil && (s.singleCalls+len(s.batchLens)+len(s.preparedBatchLens)) >= s.failAfterCalls {
		return nil, s.failErr
	}
	s.preparedBatchLens = append(s.preparedBatchLens, len(leafPages))
	s.totalPages += len(leafPages)
	offset := s.next
	s.next += uint64(len(leafPages))*page.PageSize + 32
	refs = refs[:0]
	for i, lp := range leafPages {
		ptr := page.LeafLogPtr{
			FileID:           1,
			Offset:           offset,
			RecordLengthHint: page.ValuePtrMarkGrouped(page.PageSize, uint8(i)),
			SubIndex:         uint16(i),
		}
		s.pages[ptr] = append([]byte(nil), lp...)
		refs = append(refs, page.LeafLogChildRef(ptr))
	}
	return refs, nil
}

func newSerialLeafTestTree(t *testing.T, log LeafPageLog, reader LeafPageReader, seedKeys int, valSize int) (*pager.Pager, *Zipper, uint64, map[string][]byte) {
	t.Helper()
	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })

	z := New(p, &MockAllocator{p: p})
	z.SetOuterLeavesInValueLog(true)
	z.SetLeafPageLog(log)
	z.SetLeafPageReader(reader)

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("pager.Alloc: %v", err)
	}
	data, err := p.GetForWrite(rootID)
	if err != nil {
		t.Fatalf("pager.GetForWrite: %v", err)
	}
	n := node.NewNode(data)
	n.SetPageID(rootID)
	n.SetType(page.PageTypeLeaf)
	n.UpdateChecksum()

	expected := make(map[string][]byte, seedKeys)
	b := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
	defer func() { _ = b.Close() }()
	for i := 0; i < seedKeys; i++ {
		key := fmt.Sprintf("k-%06d-seed", i*2)
		val := bytes.Repeat([]byte{byte('a' + (i % 26))}, valSize)
		if err := b.Set([]byte(key), val); err != nil {
			t.Fatalf("batch.Set: %v", err)
		}
		expected[key] = val
	}
	newRoot, _, _, err := z.Apply(rootID, b)
	if err != nil {
		t.Fatalf("seed Apply: %v", err)
	}
	return p, z, newRoot, expected
}

func collectAllTreeEntries(t *testing.T, p *pager.Pager, reader tree.ValueLogReader, rootID uint64) map[string][]byte {
	t.Helper()
	tr := tree.New(p, reader, rootID)
	it := tr.Iterator(nil, nil)
	defer func() { _ = it.Close() }()
	got := make(map[string][]byte)
	var prev []byte
	for it.Valid() {
		k := append([]byte(nil), it.Key()...)
		v := append([]byte(nil), it.Value()...)
		if prev != nil && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("out-of-order keys in tree: prev=%q cur=%q", prev, k)
		}
		prev = k
		got[string(k)] = v
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	return got
}

func assertTreeMatchesMap(t *testing.T, p *pager.Pager, reader tree.ValueLogReader, rootID uint64, want map[string][]byte) {
	t.Helper()
	got := collectAllTreeEntries(t, p, reader, rootID)
	if len(got) != len(want) {
		t.Fatalf("tree key count=%d want %d", len(got), len(want))
	}
	for k, wv := range want {
		gv, ok := got[k]
		if !ok {
			t.Fatalf("missing key %q", k)
		}
		if !bytes.Equal(gv, wv) {
			t.Fatalf("value mismatch for %q: got len=%d want len=%d", k, len(gv), len(wv))
		}
	}
}

func TestSerialApplyCoalescesOuterLeafAppends(t *testing.T) {
	const seedKeys = 1600
	const valSize = 96

	batchedStore := newSerialBatchSpyStore()
	pBatch, zBatch, rootBatch, expected := newSerialLeafTestTree(t, batchedStore, batchedStore, seedKeys, valSize)

	singleBacking := newSerialBatchSpyStore()
	singleStore := &serialSingleOnlyLeafStore{inner: singleBacking}
	pRef, zRef, rootRef, _ := newSerialLeafTestTree(t, singleStore, singleStore, seedKeys, valSize)

	batchedStore.resetStats()
	singleBacking.resetStats()

	delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
	defer func() { _ = delta.Close() }()
	for i := 0; i < seedKeys; i += 2 {
		// Update existing keys across many leaves.
		key := fmt.Sprintf("k-%06d-seed", i*2)
		val := bytes.Repeat([]byte{byte('A' + (i % 26))}, valSize)
		if err := delta.Set([]byte(key), val); err != nil {
			t.Fatalf("delta.Set update: %v", err)
		}
		expected[key] = val
	}
	for i := 0; i < seedKeys; i += 3 {
		// Insert new keys causing leaf splits across siblings.
		key := fmt.Sprintf("k-%06d-ins", i*2+1)
		val := bytes.Repeat([]byte{byte('0' + (i % 10))}, valSize)
		if err := delta.Set([]byte(key), val); err != nil {
			t.Fatalf("delta.Set insert: %v", err)
		}
		expected[key] = val
	}

	opts := ApplyOptions{
		ParallelApplyConcurrency: 1,
		SpanNativeApply:          false,
		CollectOldPointerRefs:    true,
	}
	resBatch, err := zBatch.ApplyWithOptions(rootBatch, delta, opts)
	if err != nil {
		t.Fatalf("batched serial ApplyWithOptions: %v", err)
	}
	resRef, err := zRef.ApplyWithOptions(rootRef, delta, opts)
	if err != nil {
		t.Fatalf("unbatched serial ApplyWithOptions: %v", err)
	}

	calls := batchedStore.totalAppendCalls()
	if len(batchedStore.batchLens) == 0 {
		t.Fatalf("expected multi-page AppendLeafPages calls in serial apply, got singleCalls=%d batchLens=%v", batchedStore.singleCalls, batchedStore.batchLens)
	}
	avgPagesPerCall := float64(batchedStore.totalPages) / float64(calls)
	if avgPagesPerCall < 4.0 {
		t.Fatalf("expected average >= 4.0 pages/call in serial apply, got %.2f (totalPages=%d calls=%d single=%d batchLens=%v)",
			avgPagesPerCall, batchedStore.totalPages, calls, batchedStore.singleCalls, batchedStore.batchLens)
	}
	if calls*4 > batchedStore.totalPages {
		t.Fatalf("expected far fewer append calls than pages: calls=%d totalPages=%d", calls, batchedStore.totalPages)
	}

	if resBatch.Metrics.ZipperLeafPagesWritten != resRef.Metrics.ZipperLeafPagesWritten {
		t.Fatalf("ZipperLeafPagesWritten=%d want %d", resBatch.Metrics.ZipperLeafPagesWritten, resRef.Metrics.ZipperLeafPagesWritten)
	}
	if resBatch.Metrics.ZipperLeafLogOutputAppendPages != resRef.Metrics.ZipperLeafLogOutputAppendPages {
		t.Fatalf("ZipperLeafLogOutputAppendPages=%d want %d", resBatch.Metrics.ZipperLeafLogOutputAppendPages, resRef.Metrics.ZipperLeafLogOutputAppendPages)
	}
	if resBatch.Metrics.ZipperLeafLogRecordHintBytesWritten != resRef.Metrics.ZipperLeafLogRecordHintBytesWritten {
		t.Fatalf("ZipperLeafLogRecordHintBytesWritten=%d want %d", resBatch.Metrics.ZipperLeafLogRecordHintBytesWritten, resRef.Metrics.ZipperLeafLogRecordHintBytesWritten)
	}
	if resBatch.Metrics.ZipperInternalPagesWritten != resRef.Metrics.ZipperInternalPagesWritten {
		t.Fatalf("ZipperInternalPagesWritten=%d want %d", resBatch.Metrics.ZipperInternalPagesWritten, resRef.Metrics.ZipperInternalPagesWritten)
	}
	if resBatch.Metrics.ZipperInternalParallelMerges != 0 {
		t.Fatalf("expected serial apply (0 parallel internal merges), got %d", resBatch.Metrics.ZipperInternalParallelMerges)
	}

	// Verify RawLeafReferenceDelta contains exact real FileIDs (never placeholder ^uint32(0)).
	batchDelta := make(map[uint32]int64)
	okBatch, err := zBatch.RawLeafReferenceDelta(&resBatch, rootBatch, resBatch.RootID, func(id uint32, d int64) error {
		batchDelta[id] += d
		return nil
	})
	if err != nil || !okBatch {
		t.Fatalf("batched RawLeafReferenceDelta ok=%v err=%v", okBatch, err)
	}
	refDelta := make(map[uint32]int64)
	okRef, err := zRef.RawLeafReferenceDelta(&resRef, rootRef, resRef.RootID, func(id uint32, d int64) error {
		refDelta[id] += d
		return nil
	})
	if err != nil || !okRef {
		t.Fatalf("ref RawLeafReferenceDelta ok=%v err=%v", okRef, err)
	}
	if len(batchDelta) != len(refDelta) {
		t.Fatalf("RawLeafReferenceDelta mismatch: got=%v want=%v", batchDelta, refDelta)
	}
	for id, wantCount := range refDelta {
		if batchDelta[id] != wantCount {
			t.Fatalf("RawLeafReferenceDelta[%d]=%d want %d (all=%v)", id, batchDelta[id], wantCount, batchDelta)
		}
	}

	assertTreeMatchesMap(t, pBatch, batchedStore, resBatch.RootID, expected)
	assertTreeMatchesMap(t, pRef, singleStore, resRef.RootID, expected)
}

func TestSerialApplyOuterLeafBatchingInternalSplitAndBufferOwnership(t *testing.T) {
	// Force internal splits during serial apply while batching outer leaves across siblings.
	const seedKeys = 2400
	const valSize = 110

	store := newSerialBatchSpyStore()
	p, z, rootID, expected := newSerialLeafTestTree(t, store, store, seedKeys, valSize)
	z.SetFillTargets(1_000_000, 350_000)
	store.resetStats()

	delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
	defer func() { _ = delta.Close() }()
	for i := 0; i < seedKeys; i++ {
		key := fmt.Sprintf("k-%06d-split-ins", i*2+1)
		val := make([]byte, valSize)
		for j := range val {
			val[j] = byte((i + j) % 251)
		}
		if err := delta.Set([]byte(key), val); err != nil {
			t.Fatalf("delta.Set: %v", err)
		}
		expected[key] = val
	}

	res, err := z.ApplyWithOptions(rootID, delta, ApplyOptions{
		ParallelApplyConcurrency: 1,
		SpanNativeApply:          false,
		CollectOldPointerRefs:    true,
	})
	if err != nil {
		t.Fatalf("ApplyWithOptions: %v", err)
	}
	if len(store.batchLens) == 0 {
		t.Fatalf("expected batched leaf appends during internal-splitting serial apply, single=%d", store.singleCalls)
	}
	if res.Metrics.ZipperInternalPagesWritten < 2 {
		t.Fatalf("expected internal node splits (>=2 internal pages written), got %d", res.Metrics.ZipperInternalPagesWritten)
	}
	assertTreeMatchesMap(t, p, store, res.RootID, expected)
}

func TestSerialApplyOuterLeafBatchingDeletesAndLeafRefCache(t *testing.T) {
	const seedKeys = 1600
	const valSize = 96

	store := newSerialBatchSpyStore()
	p, z, rootID, expected := newSerialLeafTestTree(t, store, store, seedKeys, valSize)
	store.resetStats()

	delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
	defer func() { _ = delta.Close() }()
	// Delete 75% of keys to trigger maintenance=true, leafRefCache, and coalesceLeafChildren.
	for i := 0; i < seedKeys; i++ {
		if i%4 != 0 {
			key := fmt.Sprintf("k-%06d-seed", i*2)
			if err := delta.Delete([]byte(key)); err != nil {
				t.Fatalf("delta.Delete: %v", err)
			}
			delete(expected, key)
		}
	}

	res, err := z.ApplyWithOptions(rootID, delta, ApplyOptions{
		ParallelApplyConcurrency: 1,
		SpanNativeApply:          false,
		CollectOldPointerRefs:    true,
	})
	if err != nil {
		t.Fatalf("delete maintenance ApplyWithOptions: %v", err)
	}
	if len(store.batchLens) == 0 {
		t.Fatalf("expected multi-page AppendLeafPages calls during serial delete maintenance, single=%d batchLens=%v", store.singleCalls, store.batchLens)
	}
	assertTreeMatchesMap(t, p, store, res.RootID, expected)
}

func TestSerialApplyOuterLeafBatchingDeleteRange(t *testing.T) {
	const seedKeys = 1200
	const valSize = 96

	store := newSerialBatchSpyStore()
	p, z, rootID, expected := newSerialLeafTestTree(t, store, store, seedKeys, valSize)
	store.resetStats()

	delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
	defer func() { _ = delta.Close() }()
	startKey := fmt.Sprintf("k-%06d-seed", 200*2)
	endKey := fmt.Sprintf("k-%06d-seed", 900*2)
	if err := delta.DeleteRange([]byte(startKey), []byte(endKey)); err != nil {
		t.Fatalf("delta.DeleteRange: %v", err)
	}
	for i := 200; i < 900; i++ {
		delete(expected, fmt.Sprintf("k-%06d-seed", i*2))
	}

	res, err := z.ApplyWithOptions(rootID, delta, ApplyOptions{
		ParallelApplyConcurrency: 1,
		SpanNativeApply:          false,
	})
	if err != nil {
		t.Fatalf("delete-range ApplyWithOptions: %v", err)
	}
	if len(store.batchLens) == 0 {
		t.Fatalf("expected multi-page AppendLeafPages calls during serial delete-range, single=%d batchLens=%v", store.singleCalls, store.batchLens)
	}
	assertTreeMatchesMap(t, p, store, res.RootID, expected)
}

func TestSerialApplyOuterLeafBatchingErrorsAndOutputPageLimit(t *testing.T) {
	t.Run("append-error", func(t *testing.T) {
		store := newSerialBatchSpyStore()
		p, z, rootID, expected := newSerialLeafTestTree(t, store, store, 1000, 96)
		store.resetStats()

		wantErr := errors.New("injected leaf batch append failure")
		store.failAfterCalls = 0
		store.failErr = wantErr

		delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
		defer func() { _ = delta.Close() }()
		for i := 0; i < 1000; i += 2 {
			key := fmt.Sprintf("k-%06d-seed", i*2)
			_ = delta.Set([]byte(key), bytes.Repeat([]byte{'z'}, 96))
		}
		_, err := z.ApplyWithOptions(rootID, delta, ApplyOptions{ParallelApplyConcurrency: 1, SpanNativeApply: false})
		if !errors.Is(err, wantErr) {
			t.Fatalf("err=%v want %v", err, wantErr)
		}

		// Clear error and verify subsequent apply succeeds cleanly (no poisoned pool).
		store.failErr = nil
		for i := 0; i < 1000; i += 2 {
			expected[fmt.Sprintf("k-%06d-seed", i*2)] = bytes.Repeat([]byte{'z'}, 96)
		}
		res, err := z.ApplyWithOptions(rootID, delta, ApplyOptions{ParallelApplyConcurrency: 1, SpanNativeApply: false})
		if err != nil {
			t.Fatalf("retry after error: %v", err)
		}
		assertTreeMatchesMap(t, p, store, res.RootID, expected)
	})

	t.Run("read-error", func(t *testing.T) {
		store := newSerialBatchSpyStore()
		_, z, rootID, _ := newSerialLeafTestTree(t, store, store, 1000, 96)
		store.resetStats()

		wantErr := errors.New("injected leaf read failure")
		store.readFailAfter = 3
		store.readErr = wantErr

		delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
		defer func() { _ = delta.Close() }()
		for i := 0; i < 1000; i += 2 {
			_ = delta.Set([]byte(fmt.Sprintf("k-%06d-seed", i*2)), bytes.Repeat([]byte{'q'}, 96))
		}
		_, err := z.ApplyWithOptions(rootID, delta, ApplyOptions{ParallelApplyConcurrency: 1, SpanNativeApply: false})
		if !errors.Is(err, wantErr) {
			t.Fatalf("err=%v want %v", err, wantErr)
		}
	})

	t.Run("output-page-limit", func(t *testing.T) {
		store := newSerialBatchSpyStore()
		_, z, rootID, _ := newSerialLeafTestTree(t, store, store, 1200, 96)
		store.resetStats()

		const limit = 8
		z.SetOutputPageLimit(limit)

		delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
		defer func() { _ = delta.Close() }()
		for i := 0; i < 1200; i += 2 {
			_ = delta.Set([]byte(fmt.Sprintf("k-%06d-seed", i*2)), bytes.Repeat([]byte{'x'}, 96))
		}
		_, err := z.ApplyWithOptions(rootID, delta, ApplyOptions{ParallelApplyConcurrency: 1, SpanNativeApply: false})
		if !errors.Is(err, ErrOutputPageLimit) {
			t.Fatalf("err=%v want ErrOutputPageLimit", err)
		}
		if store.totalPages > limit {
			t.Fatalf("appended %d leaf pages exceeding output limit %d", store.totalPages, limit)
		}
	})
}

func TestSerialApplyOuterLeafBatchingPreparedChildRefLog(t *testing.T) {
	const seedKeys = 1600
	const valSize = 96

	store := &serialPreparedChildRefSpyStore{serialBatchSpyStore: newSerialBatchSpyStore()}
	p, z, rootID, expected := newSerialLeafTestTree(t, store, store, seedKeys, valSize)
	store.resetStats()

	delta := batch.New(panicValueReader{}, page.DefaultInlineThreshold)
	defer func() { _ = delta.Close() }()
	for i := 0; i < seedKeys; i += 2 {
		key := fmt.Sprintf("k-%06d-seed", i*2)
		val := bytes.Repeat([]byte{byte('A' + (i % 26))}, valSize)
		if err := delta.Set([]byte(key), val); err != nil {
			t.Fatalf("delta.Set: %v", err)
		}
		expected[key] = val
	}

	res, err := z.ApplyWithOptions(rootID, delta, ApplyOptions{
		ParallelApplyConcurrency: 1,
		SpanNativeApply:          false,
		CollectOldPointerRefs:    true,
	})
	if err != nil {
		t.Fatalf("prepared serial ApplyWithOptions: %v", err)
	}
	if len(store.preparedBatchLens) == 0 {
		t.Fatalf("expected AppendPreparedLeafPageChildRefs calls, got prepared=%v batch=%v single=%d",
			store.preparedBatchLens, store.batchLens, store.singleCalls)
	}
	avgPagesPerCall := float64(store.totalPages) / float64(store.totalAppendCalls())
	if avgPagesPerCall < 4.0 {
		t.Fatalf("expected average >= 4.0 pages/call, got %.2f (prepared=%v single=%d)",
			avgPagesPerCall, store.preparedBatchLens, store.singleCalls)
	}
	assertTreeMatchesMap(t, p, store, res.RootID, expected)
}
