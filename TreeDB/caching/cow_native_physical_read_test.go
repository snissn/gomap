package caching

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/snissn/compress/zstd"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/dictdb"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/transactionowner"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
)

// Distinct captures share one exact basis, not a retained current Collection
// snapshot. A later physical handoff cannot replace the old capture's root.
func TestCOWNativeBasisWorkspaceLifetime(t *testing.T) {
	db := cowPointerFixture(t)
	db.valueLogThreshold = 64
	if err := db.Set([]byte("a"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	a, err := db.acquireCOWSnapshotWithError()
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := db.acquireCOWSnapshotWithError()
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	basis, budget := a.cowCut.basis, db.cow.budget
	if b.cowCut.basis != basis {
		t.Fatal("fresh captures do not share immutable basis")
	}
	token, ok := basis.snapshot.StateToken()
	if !ok {
		t.Fatal("missing basis")
	}
	// Real same-budget preallocation refusal: no reusable partial is installed.
	before := budget.Stats()
	overhead := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	pressure, err := budget.AcquireExternal(budget.Limits().MaxInFlightBytes - before.ReservedBytes - overhead)
	if err != nil {
		t.Fatal(err)
	}
	_, laneOwner := basis.readLane(cowReadKeyHash([]byte("a")) % uint32(len(basis.readSlots)+1))
	if _, err = basis.nativeEntryAtRoot(db.cow, nil, token.RootPageID, []byte("a"), true); !errors.Is(err, memtable.ErrCOWCapacity) || *laneOwner != nil {
		t.Fatalf("admission refusal: %v", err)
	}
	pressure.Close()
	check := func() {
		t.Helper()
		entry, err := basis.nativeEntryAtRoot(db.cow, nil, token.RootPageID, []byte("a"), true)
		if err != nil || string(entry.Value) != "old" || cap(entry.Value) != len(entry.Value) {
			t.Errorf("old physical read: %q %v", entry.Value, err)
			return
		}
		entry.Value[0] = '!'
	}
	check()
	workspace, point, receipt := *laneOwner, (*laneOwner).point, (*laneOwner).lease
	var wg sync.WaitGroup
	entered := make(chan struct{}, 8)
	resume := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			check()
			entered <- struct{}{}
			<-resume
			for j := 0; j < 16; j++ {
				check()
			}
		}()
	}
	for i := 0; i < 8; i++ {
		<-entered
	}
	close(resume)
	// Close one capture while distinct retained captures continue shared reads.
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if *laneOwner != workspace || (*laneOwner).point != point {
		t.Fatal("fresh read reallocated physical workspace")
	}
	if err := db.Set([]byte("a"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	check()
	if db.cow.cut.basis == basis {
		t.Fatal("physical handoff reused old basis")
	}
	// Only b now retains old basis. Clear observer aliases before final release.
	workspace, point, basis = nil, nil, nil
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(receipt.Resize(1), memtable.ErrCOWClosed) {
		t.Fatal("last old-basis owner did not refund workspace")
	}
	receipt = nil
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if stats := budget.Stats(); stats.TotalBytes != 0 || stats.Sources != 0 {
		t.Fatal("final original ownership", stats)
	}
}

// Refuse the real provider's snapshot stage after it has admitted a partial
// definition owner. The caller must retire that owner even on preparation error.
type cowNativeDefinitionRefusal struct{ cowDictionaryReadProvider }

var errCOWNativeDefinitionRefused = errors.New("native definition admission refused")

func (p cowNativeDefinitionRefusal) PrepareDictionaryReadDefinition(id uint64, limits valuelog.COWReadLimits, resources int, admit func(dictdb.DictionaryReadAllocationSizes) (func(), error)) (*dictdb.DictionaryReadDefinition, error) {
	stage := 0
	return p.cowDictionaryReadProvider.PrepareDictionaryReadDefinition(id, limits, resources, func(s dictdb.DictionaryReadAllocationSizes) (func(), error) {
		stage++
		if stage == 2 {
			return nil, errCOWNativeDefinitionRefused
		}
		return admit(s)
	})
}

// The capture and the original conditional transaction must share one real
// dictionary-free ZSTD decoder. Retained output still needs its own original
// receipt, and refusal must leave both opening scopes available for retry.
func TestCOWNativeValueWorkspaceAdmissionAndLifetime(t *testing.T) {
	t.Run("dictionary-free", func(t *testing.T) { testCOWNativeValueWorkspaceAdmissionAndLifetime(t, false, false) })
	t.Run("trained-dictionary", func(t *testing.T) { testCOWNativeValueWorkspaceAdmissionAndLifetime(t, true, false) })
}

func TestCOWNativeValueDictionaryColdAfterClose(t *testing.T) {
	testCOWNativeValueWorkspaceAdmissionAndLifetime(t, true, true)
}

func testCOWNativeValueWorkspaceAdmissionAndLifetime(t *testing.T, trained, coldClose bool) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityWALOffRelaxed, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatal(err)
	}
	owner := transactionowner.New()
	if err := backend.BindPrivateCOWOwner(owner); err != nil {
		t.Fatal(err)
	}
	compression := uint8(vlogCompressionBlock)
	if trained {
		compression = uint8(vlogCompressionDict)
	}
	db, err := Open(dir, backend, Options{
		TransactionOwner: owner, DisableWAL: true, AllowUnsafe: true,
		MemtableMode: "cow_btree", FlushThreshold: 1 << 30,
		ValueLogPointerThreshold: 1, ValueLogCompression: compression, ValueLogBlockCodec: 2,
		ValueLogAutoPolicy: uint8(vlogAutoSize), ValueLogDictIncompressibleHoldBytes: -1,
	})
	if err != nil {
		if closeErr := backend.Close(); closeErr != nil {
			t.Error(closeErr)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !db.closing.Load() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	if err := backend.BindNativeSemanticBridge(owner, db); err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("native-original-pointer"), 256)
	var dictID uint64
	expectedCodec := valuelog.BlockCodecZSTD
	if trained {
		samples := make([][]byte, 8)
		for i := range samples {
			samples[i] = bytes.Repeat([]byte(fmt.Sprintf("native-original-pointer-%d|", i)), 256)
		}
		dictionary, err := zstd.BuildDict(zstd.BuildDictOptions{ID: 73, Contents: samples, History: append([]byte(nil), samples[0]...), Offsets: [3]int{1, 4, 8}, Level: zstd.SpeedFastest})
		if err != nil {
			t.Fatal(err)
		}
		store, err := dictdb.Open(dir+"/dictdb", backenddb.Options{ChunkSize: 64 << 10})
		if err != nil {
			t.Fatal(err)
		}
		dictID, err = store.PutDictBytes(context.Background(), dictionary)
		if err == nil {
			err = store.SetCurrent(context.Background(), dictID)
		}
		if err != nil {
			_ = store.Close()
			t.Fatal(err)
		}
		db.SetDictStore(store)
		expectedCodec = valuelog.BlockCodecNone
	}

	if err := db.Set([]byte("p"), want); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := backend.ActivateNativeSemanticOwner(); err != nil {
		t.Fatal(err)
	}
	a, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	}()
	b, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	}()
	tx, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Close(); err != nil {
			t.Error(err)
		}
	}()
	basis, budget := a.(*NativeSemanticCapture).cut.basis, db.cow.budget
	if b.(*NativeSemanticCapture).cut.basis != basis || tx.(*nativeConditionalTxn).snap.cowCut.basis != basis {
		t.Fatal("opening scopes do not retain the same immutable basis")
	}
	token, ok := a.Snapshot().StateToken()
	if !ok {
		t.Fatal("missing physical token")
	}
	entry, err := a.Snapshot().GetEntryAtRoot(token.RootPageID, []byte("p"))
	if err != nil || entry.Flags&node.FlagPointer == 0 {
		t.Fatalf("real persistent pointer: %+v %v", entry, err)
	}
	ptr := entry.ValuePtr
	f, _, err := a.Snapshot().PinnedValueLogFile(ptr.FileID)
	if err != nil {
		t.Fatal(err)
	}
	shape, err := valuelog.InspectCOWRecord(f, ptr, db.cow.readLimits())
	if err != nil || !shape.Compressed || shape.DictID != dictID {
		t.Fatalf("actual produced compression shape: %+v %v", shape, err)
	}
	entry = node.LeafEntry{}
	if coldClose {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		before := budget.Stats()
		got, err := a.(backenddb.NativePhysicalValueReader).NativeValueAtPointer(ptr, nil)
		if got != nil || !errors.Is(err, memtable.ErrCOWClosed) {
			t.Fatalf("cold closed-owner read must refuse fresh admission: len=%d err=%v", len(got), err)
		}
		after := budget.Stats()
		if after.ReservedBytes != before.ReservedBytes || after.ExternalLeases != before.ExternalLeases {
			t.Fatal("cold refusal leaked reservation", before, after)
		}
		if err := tx.Close(); err != nil {
			t.Fatal(err)
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for budget.Stats().TotalBytes != 0 {
			if time.Now().After(deadline) {
				t.Fatal("cold-close ownership did not drain", budget.Stats())
			}
			time.Sleep(time.Millisecond)
		}
		return
	}
	if trained {
		// Warm only independently retained workspace/slot metadata so a partial
		// definition refusal must leave the original reservation exactly unchanged.
		db.cow.physicalMu.Lock()
		shared, err := db.cow.physicalWorkspaceLocked(db.cow.readLimits())
		if err == nil {
			_, err = shared.addCodecSlot()
		}
		db.cow.physicalMu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		before := budget.Stats()
		capture := a.(*NativeSemanticCapture)
		provider := capture.dictionary
		capture.dictionary = cowNativeDefinitionRefusal{provider}
		got, readErr := capture.NativeValueAtPointer(ptr, nil)
		capture.dictionary = provider
		after := budget.Stats()
		if got != nil || !errors.Is(readErr, errCOWNativeDefinitionRefused) {
			t.Fatalf("partial definition refusal: %d %v", len(got), readErr)
		}
		if after.ReservedBytes != before.ReservedBytes || after.ExternalLeases != before.ExternalLeases {
			t.Fatal("partial definition owner leaked", before, after)
		}
	}
	read := func(scope backenddb.NativePhysicalValueReader) {
		t.Helper()
		got, err := scope.NativeValueAtPointer(ptr, nil)
		if err != nil || !bytes.Equal(got, want) || len(got) != cap(got) {
			t.Errorf("captured owned value: length=%d error=%v", len(got), err)
			return
		}
		got[0] ^= 1
	}
	read(a.(backenddb.NativePhysicalValueReader))
	read(tx.(backenddb.NativePhysicalValueReader))
	workspace := db.cow.physicalReader
	if workspace == nil || workspace.snapshot != nil || workspace.basis != nil || len(workspace.codecs) != 1 || workspace.codecs[0] == nil || workspace.codecs[0].codec != expectedCodec || workspace.codecs[0].id != dictID {
		t.Fatal("actual pointer did not activate the expected shared decoder")
	}
	codec, receipt := workspace.codecs[0], workspace.lease
	output, err := budget.AcquireExternal(0)
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	before := budget.Stats()
	overhead := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	pressure, err := budget.AcquireExternal(budget.Limits().MaxInFlightBytes - before.ReservedBytes - overhead)
	if err != nil {
		t.Fatal(err)
	}
	defer pressure.Close()
	var admitted uint64
	admit := func(n uint64) error {
		admitted = n
		return output.Resize(n)
	}
	if got, err := a.(backenddb.NativePhysicalValueReader).NativeValueAtPointer(ptr, admit); !errors.Is(err, memtable.ErrCOWCapacity) || got != nil || admitted != memtable.COWAllocationCharge(uint64(len(want))) {
		t.Fatalf("original output admission refusal: bytes=%d output=%d error=%v", admitted, len(got), err)
	}
	pressure.Close()
	got, err := tx.(backenddb.NativePhysicalValueReader).NativeValueAtPointer(ptr, admit)
	if err != nil || !bytes.Equal(got, want) || len(got) != cap(got) {
		t.Fatalf("retained output retry: length=%d error=%v", len(got), err)
	}
	got[0] ^= 1
	got = nil
	output.Close()
	var wg sync.WaitGroup
	entered := make(chan struct{}, 2)
	for _, scope := range []backenddb.NativePhysicalValueReader{b.(backenddb.NativePhysicalValueReader), tx.(backenddb.NativePhysicalValueReader)} {
		wg.Add(1)
		go func(scope backenddb.NativePhysicalValueReader) {
			defer wg.Done()
			read(scope)
			entered <- struct{}{}
			for i := 0; i < 16; i++ {
				read(scope)
			}
		}(scope)
	}
	<-entered
	<-entered
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if db.cow.physicalReader != workspace || workspace.codecs[0] != codec {
		t.Fatal("distinct opening scopes replaced shared decoder backing")
	}
	currentWant := bytes.Repeat([]byte("native-current-pointer"), 256)
	if err := db.Set([]byte("p"), currentWant); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if db.cow.cut.basis == basis {
		t.Fatal("checkpoint did not replace the physical basis")
	}
	read(b.(backenddb.NativePhysicalValueReader))
	read(tx.(backenddb.NativePhysicalValueReader))
	current, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	currentToken, ok := current.Snapshot().StateToken()
	if !ok {
		t.Fatal("missing current physical token")
	}
	currentEntry, err := current.Snapshot().GetEntryAtRoot(currentToken.RootPageID, []byte("p"))
	if err != nil || currentEntry.Flags&node.FlagPointer == 0 {
		t.Fatalf("current persistent pointer: %+v %v", currentEntry, err)
	}
	currentPtr := currentEntry.ValuePtr
	currentEntry = node.LeafEntry{}
	checkCurrent := func() {
		t.Helper()
		got, err := current.(backenddb.NativePhysicalValueReader).NativeValueAtPointer(currentPtr, nil)
		if err != nil || !bytes.Equal(got, currentWant) || len(got) != cap(got) {
			t.Fatalf("current original pointer: length=%d error=%v", len(got), err)
		}
		got[0] ^= 1
	}
	for i := 0; i < 8; i++ {
		checkCurrent()
		read(b.(backenddb.NativePhysicalValueReader))
	}
	if db.cow.physicalReader != workspace || workspace.codecs[0] != codec || codec.lease == nil || workspace.snapshot != nil || workspace.basis != nil {
		t.Fatal("physical handoff duplicated scratch or retained caller authority")
	}
	if basis.reader != nil && len(basis.reader.codecs) != 0 {
		t.Fatal("old physical basis retained dictionary-free decoder")
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.(backenddb.NativePhysicalValueReader).NativeValueAtPointer(ptr, nil); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("closed capture value read: %v", err)
	}
	if _, err := tx.(backenddb.NativePhysicalValueReader).NativeValueAtPointer(ptr, nil); !errors.Is(err, backenddb.ErrConditionalTxnClosed) {
		t.Fatalf("closed transaction value read: %v", err)
	}
	// DB.Close withdraws producers, not the original held cut/file authority.
	// Both warmed physical bases must retain the SAME admitted decoder until
	// the last capture ends, without attempting fresh admission after Close.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	checkCurrent()
	read(b.(backenddb.NativePhysicalValueReader))
	if db.cow.physicalReader != workspace || workspace.codecs[0] != codec {
		t.Fatal("DB.Close withdrew held decoder backing")
	}
	basis, workspace, codec = nil, nil, nil
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	checkCurrent()
	if err := current.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for budget.Stats().TotalBytes != 0 {
		if time.Now().After(deadline) {
			t.Fatal("original cleanup-only worker did not refund last cache edge", budget.Stats())
		}
		time.Sleep(time.Millisecond)
	}
	if !errors.Is(receipt.Resize(1), memtable.ErrCOWClosed) {
		t.Fatal("last original cache edge retained workspace admission")
	}
	receipt = nil
	if stats := budget.Stats(); stats.TotalBytes != 0 || stats.Sources != 0 || stats.Views != 0 {
		t.Fatal("final original ownership", stats)
	}
}

// Real captures and transactions reuse only original physical scratch. The
// returned page belongs to caller dst, including after a different retained
// basis is installed and the producer closes.
func TestCOWNativeLeafWorkspaceAdmissionAndLifetime(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityWALOffRelaxed, DisableBackgroundPrune: true, IndexOuterLeavesInValueLog: true, LeafPageReadCacheEntries: -1})
	if err != nil {
		t.Fatal(err)
	}
	owner := transactionowner.New()
	if err := backend.BindPrivateCOWOwner(owner); err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, backend, Options{
		TransactionOwner: owner, DisableWAL: true, AllowUnsafe: true,
		MemtableMode: "cow_btree", FlushThreshold: 1 << 30,
		IndexOuterLeavesInValueLog: true, ValueLogPointerThreshold: 256,
		ValueLogCompression: uint8(vlogCompressionBlock), ValueLogBlockCodec: 0,
	})
	if err != nil {
		if closeErr := backend.Close(); closeErr != nil {
			t.Error(closeErr)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !db.closing.Load() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	if err := backend.BindNativeSemanticBridge(owner, db); err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("captured-inline-leaf"), 8)
	for i := 0; i < 64; i++ {
		if err := db.Set([]byte(fmt.Sprintf("a%03d", i)), want); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := backend.ActivateNativeSemanticOwner(); err != nil {
		t.Fatal(err)
	}
	a, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	tx, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()
	basis, budget := a.(*NativeSemanticCapture).cut.basis, db.cow.budget
	if b.(*NativeSemanticCapture).cut.basis != basis || tx.(*nativeConditionalTxn).snap.cowCut.basis != basis || a.Snapshot() != basis.snapshot {
		t.Fatal("scopes do not share the exact original basis")
	}
	capturePtr := func(snapshot *backenddb.Snapshot) page.LeafLogPtr {
		t.Helper()
		var keyScratch, leafScratch [page.PageSize]byte
		var ptr page.LeafLogPtr
		stop := errors.New("capture actual leaf")
		_, err := snapshot.GetEntryExactWithFixedScratch([]byte("a000"), keyScratch[:], leafScratch[:], func(p page.LeafLogPtr, _ []byte) ([]byte, error) { ptr = p; return nil, stop })
		if !errors.Is(err, stop) || ptr.FileID == 0 {
			t.Fatalf("real leaf: %+v %v", ptr, err)
		}
		return ptr
	}
	ptr := capturePtr(a.Snapshot())
	f, _, err := a.Snapshot().PinnedValueLogFile(ptr.ValueLogFileID())
	if err != nil {
		t.Fatal(err)
	}
	limit := budget.Limits().MaxInFlightBytes
	shape, err := valuelog.InspectCOWLeafRecord(f, ptr.ValuePtr(), valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit})
	if err != nil || !shape.Compressed || shape.Codec != valuelog.BlockCodecSnappy {
		t.Fatalf("actual compressed leaf: %+v %v", shape, err)
	}
	before := budget.Stats()
	overhead := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	pressure, err := budget.AcquireExternal(limit - before.ReservedBytes - overhead)
	if err != nil {
		t.Fatal(err)
	}
	defer pressure.Close()
	f = nil // no inspected handle alias survives its owning capture
	var dst [page.PageSize]byte
	if _, err := a.(backenddb.NativePhysicalLeafReader).NativeLeafPage(ptr, dst[:]); !errors.Is(err, memtable.ErrCOWCapacity) || basis.reader != nil {
		t.Fatalf("original workspace admission refusal: reader=%p %v", basis.reader, err)
	}
	pressure.Close()
	check := func(snapshot *backenddb.Snapshot, reader backenddb.NativePhysicalLeafReader, expected []byte) {
		t.Helper()
		var keyScratch, leafScratch [page.PageSize]byte
		entry, err := snapshot.GetEntryExactWithFixedScratch([]byte("a000"), keyScratch[:], leafScratch[:], reader.NativeLeafPage)
		if err != nil || !bytes.Equal(entry.Value, expected) {
			t.Fatalf("captured leaf point: %q %v", entry.Value, err)
		}
		entry.Value[0] ^= 1
	}
	check(a.Snapshot(), a.(backenddb.NativePhysicalLeafReader), want)
	check(tx.Snapshot(), tx.(backenddb.NativePhysicalLeafReader), want)
	workspace := db.cow.physicalReader
	if workspace == nil || len(workspace.codecs) != 1 || workspace.codecs[0].codec != valuelog.BlockCodecSnappy || workspace.snapshot != nil || workspace.basis != nil {
		t.Fatal("no original shared block decoder")
	}
	codec, receipt := workspace.codecs[0], workspace.lease
	pageA, err := a.(backenddb.NativePhysicalLeafReader).NativeLeafPage(ptr, dst[:])
	if err != nil || len(pageA) != page.PageSize || &pageA[0] != &dst[0] {
		t.Fatalf("caller page backing: %v", err)
	}
	var other [page.PageSize]byte
	pageB, err := b.(backenddb.NativePhysicalLeafReader).NativeLeafPage(ptr, other[:])
	if err != nil || !bytes.Equal(pageA, pageB) {
		t.Fatalf("distinct page dst: %v", err)
	}
	pageB[0] ^= 1
	if pageA[0] == pageB[0] {
		t.Fatal("leaf page aliases shared/caller backing")
	}
	pageA, pageB = nil, nil
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 8; i++ {
			check(tx.Snapshot(), tx.(backenddb.NativePhysicalLeafReader), want)
		}
	}()
	for i := 0; i < 8; i++ {
		check(b.Snapshot(), b.(backenddb.NativePhysicalLeafReader), want)
	}
	wg.Wait()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("a000"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if db.cow.cut.basis == basis {
		t.Fatal("checkpoint kept original physical basis")
	}
	current, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	check(current.Snapshot(), current.(backenddb.NativePhysicalLeafReader), []byte("new"))
	check(b.Snapshot(), b.(backenddb.NativePhysicalLeafReader), want)
	check(tx.Snapshot(), tx.(backenddb.NativePhysicalLeafReader), want)
	if db.cow.physicalReader != workspace || workspace.codecs[0] != codec {
		t.Fatal("physical handoff replaced original decoder")
	}
	currentPtr := capturePtr(current.Snapshot())
	if _, err := current.(backenddb.NativePhysicalLeafReader).NativeLeafPage(currentPtr, nil); !errors.Is(err, valuelog.ErrCOWReadCapacity) {
		t.Fatalf("unadmitted page destination: %v", err)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.(backenddb.NativePhysicalLeafReader).NativeLeafPage(ptr, dst[:]); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("closed capture: %v", err)
	}
	if _, err := tx.(backenddb.NativePhysicalLeafReader).NativeLeafPage(ptr, dst[:]); !errors.Is(err, backenddb.ErrConditionalTxnClosed) {
		t.Fatalf("closed transaction: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// DB.Close closes the index pager. As with the value-pointer control above,
	// exercise the actual retained leaf/file authority directly, using pointers
	// selected and validated by the captured trees before producer teardown.
	checkHeldLeaf := func(reader backenddb.NativePhysicalLeafReader, ptr page.LeafLogPtr, expected []byte) {
		t.Helper()
		var leaf [page.PageSize]byte
		data, err := reader.NativeLeafPage(ptr, leaf[:])
		if err != nil {
			t.Fatal("held leaf after producer close", err)
		}
		view := node.NewNodeView(data)
		ordinal, found, err := view.SearchLeaf([]byte("a000"))
		if err != nil || !found {
			t.Fatalf("held leaf key: found=%v %v", found, err)
		}
		entry, err := view.GetLeafEntry(ordinal)
		if err != nil || !bytes.Equal(entry.Key, []byte("a000")) || !bytes.Equal(entry.Value, expected) {
			t.Fatalf("held leaf value: %q %v", entry.Value, err)
		}
		entry.Value[0] ^= 1
	}
	checkHeldLeaf(b.(backenddb.NativePhysicalLeafReader), ptr, want)
	checkHeldLeaf(current.(backenddb.NativePhysicalLeafReader), currentPtr, []byte("new"))
	basis, workspace, codec = nil, nil, nil
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := current.Close(); err != nil {
		t.Fatal(err)
	}
	// As in the value-reader control above, the original cleanup-only worker
	// owns the final closed-cache refund after the last retained cut leaves.
	deadline := time.Now().Add(5 * time.Second)
	for budget.Stats().TotalBytes != 0 {
		if time.Now().After(deadline) {
			t.Fatal("original cleanup-only worker did not refund last cache edge", budget.Stats())
		}
		time.Sleep(time.Millisecond)
	}
	if !errors.Is(receipt.Resize(1), memtable.ErrCOWClosed) {
		t.Fatal("last held cut did not refund shared decoder workspace")
	}
	receipt = nil
	if stats := budget.Stats(); stats.TotalBytes != 0 || stats.Sources != 0 {
		t.Fatal("final original ownership", stats)
	}
}

// Prove concurrent native physical reads never serialize behind basis.readMu or
// cache.physicalMu: they spill to pooled lanes and, when all lanes are held, to
// a bounded per-call admitted temporary workspace (respecting COWLimits). Also
// prove TryReleaseIdleNativeReadScratch() drains all pooled physicalSlots.
func TestCOWNativePhysicalReadContendedFallbackAndIdleScratch(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		Durability:                 backenddb.DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPageReadCacheEntries:   -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := transactionowner.New()
	if err := backend.BindPrivateCOWOwner(owner); err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, backend, Options{
		TransactionOwner:           owner,
		DisableWAL:                 true,
		AllowUnsafe:                true,
		MemtableMode:               "cow_btree",
		FlushThreshold:             1 << 30,
		IndexOuterLeavesInValueLog: true,
		ValueLogPointerThreshold:   128,
		ValueLogCompression:        uint8(vlogCompressionBlock),
		ValueLogBlockCodec:         0, // Snappy
	})
	if err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !db.closing.Load() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	if err := backend.BindNativeSemanticBridge(owner, db); err != nil {
		t.Fatal(err)
	}
	inlineWant := []byte("inline-value-small")
	pointerWant := bytes.Repeat([]byte("pointer-value-payload-"), 32)
	for i := 0; i < 64; i++ {
		if err := db.Set([]byte(fmt.Sprintf("k%03d", i)), inlineWant); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Set([]byte("ptr-key"), pointerWant); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := backend.ActivateNativeSemanticOwner(); err != nil {
		t.Fatal(err)
	}
	capRaw, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	defer capRaw.Close()
	capture := capRaw.(*NativeSemanticCapture)
	basis := capture.cut.basis
	budget := db.cow.budget
	token, ok := capture.Snapshot().StateToken()
	if !ok {
		t.Fatal("missing basis state token")
	}

	// Find a real leaf pointer and value pointer.
	var leafPtr page.LeafLogPtr
	var ks, ls [page.PageSize]byte
	stop := errors.New("stop")
	_, err = capture.Snapshot().GetEntryExactWithFixedScratch([]byte("k000"), ks[:], ls[:], func(p page.LeafLogPtr, _ []byte) ([]byte, error) {
		leafPtr = p
		return nil, stop
	})
	if !errors.Is(err, stop) || leafPtr.FileID == 0 {
		t.Fatalf("expected outer leaf ptr, got %+v err=%v", leafPtr, err)
	}
	ptrEntry, err := capture.NativeEntryAtRoot(token.RootPageID, []byte("ptr-key"), false)
	if err != nil || ptrEntry.Flags&node.FlagPointer == 0 {
		t.Fatalf("expected value pointer entry, got %+v err=%v", ptrEntry, err)
	}
	valPtr := ptrEntry.ValuePtr

	runWithTimeout := func(label string, fn func() error) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- fn() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s: %v", label, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%s blocked while mutexes were held", label)
		}
	}

	// 1. Hold lane-0 locks (basis.readMu + physicalMu): reads must spill to
	// readSlots / bounded per-call temporary workspaces and complete immediately
	// without leaking reservations.
	basis.readMu.Lock()
	db.cow.physicalMu.Lock()
	runWithTimeout("lane-0 held NativeEntryAtRoot", func() error {
		e, err := capture.NativeEntryAtRoot(token.RootPageID, []byte("k000"), true)
		if err != nil {
			return err
		}
		if !bytes.Equal(e.Value, inlineWant) {
			return fmt.Errorf("got %q want %q", e.Value, inlineWant)
		}
		return nil
	})
	runWithTimeout("lane-0 held NativeLeafPage", func() error {
		var dst [page.PageSize]byte
		got, err := capture.NativeLeafPage(leafPtr, dst[:])
		if err != nil {
			return err
		}
		if len(got) != page.PageSize {
			return fmt.Errorf("len=%d", len(got))
		}
		return nil
	})
	runWithTimeout("lane-0 held NativeValueAtPointer", func() error {
		got, err := capture.NativeValueAtPointer(valPtr, nil)
		if err != nil {
			return err
		}
		if !bytes.Equal(got, pointerWant) {
			return fmt.Errorf("len=%d want=%d", len(got), len(pointerWant))
		}
		return nil
	})
	db.cow.physicalMu.Unlock()
	basis.readMu.Unlock()

	// 2. Hold ALL basis read lanes AND all physical lanes (lane 0 + physicalSlots):
	// reads must spill to bounded per-call admitted temporary workspaces and
	// complete immediately, releasing all temporary reservations upon return.
	basis.readMu.Lock()
	for i := range basis.readSlots {
		basis.readSlots[i].mu.Lock()
	}
	db.cow.physicalMu.Lock()
	for i := range db.cow.physicalSlots {
		db.cow.physicalSlots[i].mu.Lock()
	}
	beforeTemp := budget.Stats()
	runWithTimeout("all lanes held NativeEntryAtRoot", func() error {
		e, err := capture.NativeEntryAtRoot(token.RootPageID, []byte("k000"), true)
		if err != nil {
			return err
		}
		if !bytes.Equal(e.Value, inlineWant) {
			return fmt.Errorf("got %q want %q", e.Value, inlineWant)
		}
		return nil
	})
	runWithTimeout("all lanes held NativeLeafPage", func() error {
		var dst [page.PageSize]byte
		got, err := capture.NativeLeafPage(leafPtr, dst[:])
		if err != nil {
			return err
		}
		if len(got) != page.PageSize {
			return fmt.Errorf("len=%d", len(got))
		}
		return nil
	})
	runWithTimeout("all lanes held NativeValueAtPointer", func() error {
		got, err := capture.NativeValueAtPointer(valPtr, nil)
		if err != nil {
			return err
		}
		if !bytes.Equal(got, pointerWant) {
			return fmt.Errorf("len=%d want=%d", len(got), len(pointerWant))
		}
		return nil
	})
	afterTemp := budget.Stats()
	if afterTemp.ReservedBytes != beforeTemp.ReservedBytes || afterTemp.ExternalLeases != beforeTemp.ExternalLeases {
		t.Fatalf("temporary workspace leaked budget: before=%+v after=%+v", beforeTemp, afterTemp)
	}

	// Exhaust budget while all lanes are held: temporary workspace admission
	// must refuse cleanly with ErrCOWCapacity.
	overhead := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	pressure, err := budget.AcquireExternal(budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes - overhead)
	if err != nil {
		t.Fatal(err)
	}
	runWithTimeout("all lanes held + full budget NativeEntryAtRoot", func() error {
		_, err := capture.NativeEntryAtRoot(token.RootPageID, []byte("k000"), true)
		if !errors.Is(err, memtable.ErrCOWCapacity) {
			return fmt.Errorf("got err=%v want ErrCOWCapacity", err)
		}
		return nil
	})
	runWithTimeout("all lanes held + full budget NativeValueAtPointer", func() error {
		_, err := capture.NativeValueAtPointer(valPtr, nil)
		if !errors.Is(err, memtable.ErrCOWCapacity) {
			return fmt.Errorf("got err=%v want ErrCOWCapacity", err)
		}
		return nil
	})
	pressure.Close()

	for i := range db.cow.physicalSlots {
		db.cow.physicalSlots[i].mu.Unlock()
	}
	db.cow.physicalMu.Unlock()
	for i := range basis.readSlots {
		basis.readSlots[i].mu.Unlock()
	}
	basis.readMu.Unlock()

	// 3. High concurrency storm (24 readers > 16 lanes) exercising lanes + temp fallback.
	var wg sync.WaitGroup
	errs := make(chan error, 24)
	for g := 0; g < 24; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var dst [page.PageSize]byte
			for j := 0; j < 32; j++ {
				k := []byte(fmt.Sprintf("k%03d", (id+j)%64))
				e, err := capture.NativeEntryAtRoot(token.RootPageID, k, true)
				if err != nil || !bytes.Equal(e.Value, inlineWant) {
					errs <- fmt.Errorf("g=%d entry err=%v val=%q", id, err, e.Value)
					return
				}
				if j%4 == 0 {
					v, err := capture.NativeValueAtPointer(valPtr, nil)
					if err != nil || !bytes.Equal(v, pointerWant) {
						errs <- fmt.Errorf("g=%d value err=%v len=%d", id, err, len(v))
						return
					}
				}
				if j%4 == 1 {
					p, err := capture.NativeLeafPage(leafPtr, dst[:])
					if err != nil || len(p) != page.PageSize {
						errs <- fmt.Errorf("g=%d leaf err=%v len=%d", id, err, len(p))
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if stats := budget.Stats(); stats.TotalBytes != 0 || stats.ExternalLeases != 0 {
		t.Fatalf("close leaked budget: %+v", stats)
	}
}

func TestCOWNativeValueBlockMultiLaneAndGroupedFrameCache(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		Durability:                 backenddb.DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		ValueLog: backenddb.ValueLogOptions{
			GroupedFrameCacheEntries:  512,
			GroupedFrameCacheMaxBytes: 16 << 20,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := transactionowner.New()
	if err := backend.BindPrivateCOWOwner(owner); err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	db, err := Open(dir, backend, Options{
		TransactionOwner:           owner,
		DisableWAL:                 true,
		AllowUnsafe:                true,
		MemtableMode:               "cow_btree",
		COWMemtableLimits:          cowStandaloneLimitsForTest(),
		FlushThreshold:             1 << 30,
		IndexOuterLeavesInValueLog: true,
		ValueLogPointerThreshold:   128,
		ValueLogCompression:        uint8(vlogCompressionBlock),
		ValueLogBlockCodec:         1, // LZ4
	})
	if err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !db.closing.Load() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	if err := backend.BindNativeSemanticBridge(owner, db); err != nil {
		t.Fatal(err)
	}

	const numDocs = 128
	wants := make([][]byte, numDocs)
	batch := db.NewBatch()
	for i := 0; i < numDocs; i++ {
		v := bytes.Repeat([]byte(fmt.Sprintf("lz4-block-doc-%04d|", i)), 56) // ~1 KiB > pointer threshold
		wants[i] = v
		if err := batch.Set([]byte(fmt.Sprintf("doc-%04d", i)), v); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Write(); err != nil {
		t.Fatal(err)
	}
	if err := batch.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := backend.ActivateNativeSemanticOwner(); err != nil {
		t.Fatal(err)
	}
	capRaw, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	defer capRaw.Close()
	capture := capRaw.(*NativeSemanticCapture)
	token, ok := capture.Snapshot().StateToken()
	if !ok {
		t.Fatal("missing basis state token")
	}

	ptrs := make([]page.ValuePtr, numDocs)
	for i := 0; i < numDocs; i++ {
		e, err := capture.NativeEntryAtRoot(token.RootPageID, []byte(fmt.Sprintf("doc-%04d", i)), false)
		if err != nil || e.Flags&node.FlagPointer == 0 {
			t.Fatalf("doc %d expected pointer entry, got %+v err=%v", i, e, err)
		}
		ptrs[i] = e.ValuePtr
	}

	// 1. Hold Lane 0: LZ4 block value read must spill to physicalSlots (reusing
	// pre-admitted block decoder) rather than allocating throwaway stack scratch.
	db.cow.physicalMu.Lock()
	var dst []byte
	got, err := capture.NativeValueAtPointerInto(ptrs[0], dst, nil)
	if err != nil || !bytes.Equal(got, wants[0]) {
		db.cow.physicalMu.Unlock()
		t.Fatalf("spillover LZ4 value read: len=%d err=%v", len(got), err)
	}
	warmSpillSlots := 0
	for i := range db.cow.physicalSlots {
		db.cow.physicalSlots[i].mu.Lock()
		if db.cow.physicalSlots[i].reader != nil {
			warmSpillSlots++
		}
		db.cow.physicalSlots[i].mu.Unlock()
	}
	db.cow.physicalMu.Unlock()
	if warmSpillSlots == 0 {
		t.Fatal("LZ4 block value read did not populate a pooled physicalSlots lane when lane 0 was held")
	}

	// 2. Concurrent readers across all 128 pointers hit the verified grouped-frame cache.
	var wg sync.WaitGroup
	errs := make(chan error, 24)
	for g := 0; g < 24; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 0, 2048)
			for j := 0; j < numDocs; j++ {
				idx := (id*13 + j) % numDocs
				v, err := capture.NativeValueAtPointerInto(ptrs[idx], buf[:0], nil)
				if err != nil || !bytes.Equal(v, wants[idx]) {
					errs <- fmt.Errorf("g=%d idx=%d err=%v len=%d", id, idx, err, len(v))
					return
				}
				buf = v[:0]
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if stats := db.cow.budget.Stats(); stats.TotalBytes != 0 || stats.ExternalLeases != 0 {
		t.Fatalf("close leaked budget: %+v", stats)
	}
}

func TestCOWReadNativePhysicalLeafByteSplit4(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		ValueLog: backenddb.ValueLogOptions{
			Compression:        backenddb.ValueLogCompressionBlock,
			BlockCodec:         backenddb.ValueLogBlockZSTD,
			AllowOuterLeafZSTD: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := transactionowner.New()
	if err := backend.BindPrivateCOWOwner(owner); err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, backend, Options{
		TransactionOwner:           owner,
		DisableWAL:                 true,
		AllowUnsafe:                true,
		MemtableMode:               "cow_btree",
		COWMemtableLimits:          cowStandaloneLimitsForTest(),
		FlushThreshold:             1 << 30,
		IndexOuterLeavesInValueLog: true,
		ValueLogPointerThreshold:   512,
		ValueLogCompression:        uint8(vlogCompressionBlock),
		ValueLogBlockCodec:         2, // ZSTD (auto-selects BlockCodecZSTDByteSplit4 on compact 308B leaf)
		ValueLogAllowOuterLeafZSTD: true,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !db.closing.Load() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	if err := backend.BindNativeSemanticBridge(owner, db); err != nil {
		t.Fatal(err)
	}

	// Force a multi-leaf split where one compact outer leaf holds a single 258-byte
	// zero-filled inline value (308-byte payload -> BlockCodecZSTDByteSplit4).
	keys := make([][]byte, 0, 17)
	vals := make([][]byte, 0, 17)
	filler := make([]byte, 300)
	for i := 0; i < 16; i++ {
		k := []byte(fmt.Sprintf("a%02d", i))
		keys = append(keys, k)
		vals = append(vals, filler)
		if err := db.Set(k, filler); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	zKey := []byte("z")
	zVal := make([]byte, 258)
	keys = append(keys, zKey)
	vals = append(vals, zVal)
	if err := db.Set(zKey, zVal); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := backend.ActivateNativeSemanticOwner(); err != nil {
		t.Fatal(err)
	}
	capRaw, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	defer capRaw.Close()
	capture := capRaw.(*NativeSemanticCapture)
	token, ok := capture.Snapshot().StateToken()
	if !ok {
		t.Fatal("missing basis state token")
	}

	// Verify persisted outer leaves actually selected BlockCodecZSTDByteSplit4.
	leafRefs := collectLeafRefs(t, backend.Pager(), token.RootPageID)
	if len(leafRefs) == 0 {
		t.Fatalf("expected outer-leaf refs under root %d", token.RootPageID)
	}
	limit := db.cow.budget.Limits().MaxInFlightBytes
	limits := valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit}
	byteSplitLeaves := 0
	var shapes []valuelog.COWRecordShape
	for _, leafPtr := range leafRefs {
		if _, err := capture.Snapshot().WithPinnedCOWLeafRecord(leafPtr, limits, func(record backenddb.PinnedCOWLeafRead) ([]byte, error) {
			shape := record.Shape()
			shapes = append(shapes, shape)
			if shape.Compressed && shape.DictID == 0 && shape.Codec == valuelog.BlockCodecZSTDByteSplit4 {
				byteSplitLeaves++
			}
			return nil, nil
		}); err != nil {
			t.Fatalf("WithPinnedCOWLeafRecord: %v", err)
		}
	}
	if byteSplitLeaves == 0 {
		t.Fatalf("expected at least one outer leaf encoded with BlockCodecZSTDByteSplit4 (shapes=%+v)", shapes)
	}

	// 1. NativeEntryAtRoot (readInspectedPhysicalLeaf + readNativeEntryWithWorkspaceAdmitted).
	for i, key := range keys {
		entry, err := capture.NativeEntryAtRoot(token.RootPageID, key, true)
		if err != nil {
			t.Fatalf("NativeEntryAtRoot(%d): %v", i, err)
		}
		if !bytes.Equal(entry.Value, vals[i]) {
			t.Fatalf("NativeEntryAtRoot(%d) value mismatch: got %d bytes", i, len(entry.Value))
		}
	}

	// 2. NativeEntriesAtRoot (cowNativeBatchReadState.checkShape + readInspectedPhysicalLeaf).
	entries := make([]node.LeafEntry, len(keys))
	found := make([]bool, len(keys))
	if err := capture.NativeEntriesAtRoot(token.RootPageID, keys, entries, found, true); err != nil {
		t.Fatalf("NativeEntriesAtRoot: %v", err)
	}
	for i := range keys {
		if !found[i] || !bytes.Equal(entries[i].Value, vals[i]) {
			t.Fatalf("NativeEntriesAtRoot(%d) mismatch: found=%v len=%d", i, found[i], len(entries[i].Value))
		}
	}

	// 3. NativeSeekLiveKeyAtRoot (seekLiveKeyWithWorkspace).
	gotKey, ok, err := capture.NativeSeekLiveKeyAtRoot(token.RootPageID, []byte("b"), []byte("zz"))
	if err != nil || !ok || !bytes.Equal(gotKey, zKey) {
		t.Fatalf("NativeSeekLiveKeyAtRoot: key=%q ok=%v err=%v", gotKey, ok, err)
	}

	// 4. NativeScanLiveKeysAtRoot (cowNativeScanLiveKeysState.checkShape).
	var scanned [][]byte
	if err := capture.NativeScanLiveKeysAtRoot(token.RootPageID, []byte("a"), []byte("zz"), func(k []byte) (bool, error) {
		scanned = append(scanned, bytes.Clone(k))
		return true, nil
	}); err != nil {
		t.Fatalf("NativeScanLiveKeysAtRoot: %v", err)
	}
	if len(scanned) != len(keys) {
		t.Fatalf("NativeScanLiveKeysAtRoot: got %d keys want %d", len(scanned), len(keys))
	}
	for i, k := range scanned {
		if !bytes.Equal(k, keys[i]) {
			t.Fatalf("NativeScanLiveKeysAtRoot[%d]: got %q want %q", i, k, keys[i])
		}
	}

	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if stats := db.cow.budget.Stats(); stats.TotalBytes != 0 || stats.ExternalLeases != 0 {
		t.Fatalf("close leaked budget: %+v", stats)
	}
}
