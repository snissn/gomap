package valuelog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sync"
	"testing"

	"github.com/snissn/compress/huff0"
	"github.com/snissn/compress/zstd"

	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
)

func cowBoundedTestOwner(t *testing.T, raw, input uint64) (*memtable.COWBudget, *memtable.COWExternalLease, uint64) {
	t.Helper()
	sizes, err := COWBoundedDecoderRetentionSizes(raw, input, max(raw, 2048))
	if err != nil {
		t.Fatal(err)
	}
	base := retainedalloc.AllocationCharge(sizes.OwnerWrapper) + retainedalloc.AllocationCharge(raw) + retainedalloc.AllocationCharge(input)
	budget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	lease, err := budget.AcquireExternal(base)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		lease.Close()
		budget.Close()
		if s := budget.Stats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
			t.Errorf("terminal ownership: %+v", s)
		}
	})
	return budget, lease, base
}

func TestCOWBoundedDecoderDictionaryOriginalReceiptAndReset(t *testing.T) {
	samples := make([][]byte, 16)
	for i := range samples {
		samples[i] = bytes.Repeat([]byte("immutable-borrowed-definition-and-owned-result"), 128)
		samples[i][0] = byte(i)
	}
	def, err := buildBenchDict(317, samples)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(def)
	id := binary.BigEndian.Uint64(digest[:8])
	budget, lease, base := cowBoundedTestOwner(t, 1<<20, 1<<20)
	d, err := NewCOWBoundedDecoder(id, def, &def, 1<<20, 1<<20, 1<<20, lease, base)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for i := 0; i < 2; i++ {
		body, header, err := EncodeFrame(id, def, []Record{{RID: 1, Value: samples[i]}})
		if err != nil {
			t.Fatal(err)
		}
		if header.Flags&FrameFlagCompressed == 0 {
			t.Fatal("fixture did not compress")
		}
		f, p, _ := cowTestRecord(t, body, true, 0)
		shape, err := InspectCOWRecord(f, p, cowTestLimits)
		if err != nil {
			t.Fatal(err)
		}
		if got := cowTestRead(t, f, p, shape, d.Decode); !bytes.Equal(got, samples[i]) {
			t.Fatal("dictionary result")
		}
		// The caller may overwrite/reuse both buffers immediately after Decode.
		// The following operation reuses the same validated immutable definition.
	}
	if d.work.retained == 0 || budget.Stats().ExternalLeases != 1 {
		t.Fatal("continuation did not retain SAME receipt")
	}
	d.Close()
	d.Close()
	if d.decoder != nil || d.dictionary.Owner != nil || d.work.retained != 0 {
		t.Fatal("refund before final alias detach")
	}
	if got := budget.Stats().ExternalBytes; got < base {
		t.Fatalf("caller base prematurely refunded: %d < %d", got, base)
	}
}

func TestCOWBoundedDecoderRefusalIsNotQuantumRetry(t *testing.T) {
	budget, lease, base := cowBoundedTestOwner(t, 1<<20, 1<<20)
	// A true original receipt refusal occurs before library control allocation.
	stats := budget.Stats()
	headroom := budget.Limits().MaxInFlightBytes - stats.ReservedBytes
	blocker, err := budget.AcquireExternal(headroom - 1024)
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewCOWBoundedDecoder(0, nil, nil, 1<<20, 1<<20, 1<<20, lease, base)
	if d != nil || !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("constructor capacity: %p %v", d, err)
	}
	blocker.Close()
	d, err = NewCOWBoundedDecoder(0, nil, nil, 1<<20, 1<<20, 1<<20, lease, base)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	// Reuse the bounded engine's maintained rich-literal input shape: mixed
	// low-alphabet literals and repeated 1KiB spans. The fastest encoder can
	// store pure random literals raw, which legitimately needs no Retain.
	// Prove actual growth before applying pressure to this exact frame.
	want := make([]byte, 96<<10)
	x := uint32(1)
	for i := range want {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		want[i] = byte(x & 63)
		if i%2048 >= 1024 {
			want[i] = want[i-1024]
		}
	}
	payload, err := encodeBlockPayload(BlockCodecZSTD, want, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Exercise the bounded stepping decoder's retained-growth refusal path.
	if d.fast != nil {
		d.fast.Close()
		d.fast = nil
		if d.fastRetained > 0 {
			d.work.Release(d.fastRetained)
			d.fastRetained = 0
		}
	}
	cold := d.work.retained
	if got, err := d.Decode(FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, K: 1, Reserved: byte(BlockCodecZSTD)}, payload, make([]byte, len(want))); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("unpressured exact-frame witness: %v", err)
	}
	if d.work.retained <= cold {
		t.Fatalf("fixture needs actual retained growth: cold=%d warm=%d", cold, d.work.retained)
	}
	d.Close()
	// Reconstruct only the cold continuation, then force that witnessed new
	// allocation to refuse on the SAME original receipt. Do not retry capacity.
	d, err = NewCOWBoundedDecoder(0, nil, nil, 1<<20, 1<<20, 1<<20, lease, base)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if d.fast != nil {
		d.fast.Close()
		d.fast = nil
		if d.fastRetained > 0 {
			d.work.Release(d.fastRetained)
			d.fastRetained = 0
		}
	}
	stats = budget.Stats()
	headroom = budget.Limits().MaxInFlightBytes - stats.ReservedBytes
	blocker, err = budget.AcquireExternal(headroom - 1024)
	if err != nil {
		t.Fatal(err)
	}
	_, err = d.Decode(FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, K: 1, Reserved: byte(BlockCodecZSTD)}, payload, make([]byte, len(want)))
	blocker.Close()
	if !errors.Is(err, memtable.ErrCOWCapacity) || !d.Closed() || d.work.retained != 0 {
		t.Fatalf("failed operation custody: closed=%v retained=%d err=%v", d.Closed(), d.work.retained, err)
	}
}

func TestCOWBoundedDecoderExactOutputConcurrentCloseAndProvenance(t *testing.T) {
	_, lease, base := cowBoundedTestOwner(t, 1<<20, 1<<20)
	invalid := []byte("not a complete dictionary")
	digest := sha256.Sum256(invalid)
	id := binary.BigEndian.Uint64(digest[:8])
	if d, err := NewCOWBoundedDecoder(id+1, invalid, &invalid, 1<<20, 1<<20, 1<<20, lease, base); d != nil || !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
	if d, err := NewCOWBoundedDecoder(id, invalid, &invalid, 1<<20, 1<<20, 1<<20, lease, base); d != nil || err == nil {
		t.Fatal("malformed original definition accepted")
	}
	d, err := NewCOWBoundedDecoder(0, nil, nil, 1<<20, 1<<20, 1<<20, lease, base)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("record"), 128)
	payload, err := encodeBlockPayload(BlockCodecZSTD, want, nil)
	if err != nil {
		t.Fatal(err)
	}
	frame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, K: 1, Reserved: byte(BlockCodecZSTD)}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dst := make([]byte, len(want))
			got, err := d.Decode(frame, payload, dst)
			if err != nil && !errors.Is(err, ErrCOWDecoderClosed) {
				t.Error(err)
			}
			if err == nil && (!bytes.Equal(got, want) || &got[0] != &dst[0]) {
				t.Error("caller-owned exact output changed")
			}
		}()
	}
	d.Close()
	wg.Wait()
	if _, err := d.Decode(frame, payload, make([]byte, len(want))); !errors.Is(err, ErrCOWDecoderClosed) {
		t.Fatal(err)
	}
}

func TestCOWBoundedDecoderFiniteQuantumOverflowAndNoProgress(t *testing.T) {
	w := cowDecoderWork{}
	w.beginOperation()
	if err := w.nextQuantum(); err != nil {
		t.Fatal(err)
	}
	if w.Reserve(cowDecoderQuantumRecords+1, 1) {
		t.Fatal("oversized quantum unit accepted")
	}
	if err := w.nextQuantum(); !errors.Is(err, ErrCOWReadCapacity) {
		t.Fatalf("no-progress continuation: %v", err)
	}
	w.beginOperation()
	_ = w.nextQuantum()
	w.totalBytes = ^uint64(0)
	if w.Reserve(1, 1) || !errors.Is(w.err, ErrCOWReadCapacity) {
		t.Fatal("cumulative work overflow")
	}
}

func TestCOWBoundedDecoderConcatenatedFramesAndCallerBounds(t *testing.T) {
	_, lease, base := cowBoundedTestOwner(t, 1<<20, 1<<20)
	d, err := NewCOWBoundedDecoder(0, nil, nil, 1<<20, 1<<20, 1<<20, lease, base)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	a := bytes.Repeat([]byte("first-frame"), 100)
	b := bytes.Repeat([]byte("second-frame"), 100)
	pa, err := encodeBlockPayload(BlockCodecZSTD, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := encodeBlockPayload(BlockCodecZSTD, b, nil)
	if err != nil {
		t.Fatal(err)
	}
	payload := append(append([]byte(nil), pa...), pb...)
	want := append(append([]byte(nil), a...), b...)
	frame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, K: 1, Reserved: byte(BlockCodecZSTD)}
	dst := make([]byte, len(want))
	got, err := d.Decode(frame, payload, dst)
	if err != nil || !bytes.Equal(got, want) || &got[0] != &dst[0] {
		t.Fatalf("concatenated exact output: %v", err)
	}
	if _, err := d.Decode(frame, make([]byte, (1<<20)+1), dst); !errors.Is(err, ErrCOWReadCapacity) {
		t.Fatal("input cap", err)
	}
	frame.DictID = 1
	if _, err := d.Decode(frame, payload, dst); !errors.Is(err, ErrMissingDict) {
		t.Fatal("producer authentication", err)
	}
	frame.DictID = 0
	frame.Reserved = byte(BlockCodecLZ4)
	if _, err := d.Decode(frame, payload, dst); !errors.Is(err, ErrCOWReadUnsupported) {
		t.Fatal("adapter accepted another codec", err)
	}
}

// This follows the maintained cleanup API directly: an absent optional FSE
// advances a private phase with no Reserve. A false result is not by itself a
// refused work unit. Both cases were previously collapsed by the adapter.
func TestCOWBoundedDecoderCleanupPhaseYieldAndOversizedUnit(t *testing.T) {
	var table huff0.TableState
	w := cowDecoderWork{}
	w.beginOperation()
	sawPhaseOnly := false
	for {
		if err := w.nextQuantum(); err != nil {
			t.Fatalf("legal cleanup phase rejected: %v", err)
		}
		done, err := table.ClearStep(&w)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
		if w.quantum.Records == 0 && w.quantum.Bytes == 0 {
			sawPhaseOnly = true
		}
	}
	if !sawPhaseOnly {
		t.Fatal("maintained empty Huffman cleanup did not exercise phase-only yield")
	}
	// A different outcome: an actual requested unit cannot fit even a wholly
	// unused quantum. Keep finite refusal, no replenishment toward success.
	w.beginOperation()
	if err := w.nextQuantum(); err != nil {
		t.Fatal(err)
	}
	if w.Reserve(cowDecoderQuantumRecords+1, 1) {
		t.Fatal("oversized work accepted")
	}
	if err := w.nextQuantum(); !errors.Is(err, ErrCOWReadCapacity) {
		t.Fatalf("oversized fresh quantum was retried: %v", err)
	}
}

func TestCOWBoundedDecoderDictFastPathBudgetFallbackAndCleanup(t *testing.T) {
	samples := make([][]byte, 16)
	for i := range samples {
		samples[i] = bytes.Repeat([]byte("fast-dict-same-receipt-accounting-payload"), 128)
		samples[i][0] = byte(i)
	}
	def, err := buildBenchDict(419, samples)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(def)
	id := binary.BigEndian.Uint64(digest[:8])

	// 1) Roomy budget: fast decoder is admitted on the SAME receipt, decodes
	// identically, closes cleanly on corrupt payload, and refunds all retained bytes.
	budget, lease, base := cowBoundedTestOwner(t, 1<<20, 1<<20)
	d, err := NewCOWBoundedDecoder(id, def, &def, 1<<20, 1<<20, 1<<20, lease, base)
	if err != nil {
		t.Fatal(err)
	}
	if d.fast == nil || d.fastRetained == 0 {
		t.Fatalf("expected fast dict decoder admitted on roomy budget: fast=%v retained=%d", d.fast != nil, d.fastRetained)
	}
	body, header, err := EncodeFrame(id, def, []Record{{RID: 1, Value: samples[0]}})
	if err != nil {
		t.Fatal(err)
	}
	f, p, _ := cowTestRecord(t, body, true, 0)
	shape, err := InspectCOWRecord(f, p, cowTestLimits)
	if err != nil {
		t.Fatal(err)
	}
	if got := cowTestRead(t, f, p, shape, d.Decode); !bytes.Equal(got, samples[0]) {
		t.Fatal("fast dict decode mismatch")
	}
	// Corrupt payload must fail, close decoder, and refund fastRetained + bounded retained.
	if _, err := d.Decode(header, []byte{0x01, 0x02, 0x03}, make([]byte, len(samples[0]))); err == nil {
		t.Fatal("corrupt payload accepted by fast dict decoder")
	}
	if !d.Closed() || d.fast != nil || d.fastRetained != 0 || d.work.retained != 0 {
		t.Fatalf("corrupt decode did not cleanly refund: closed=%v fast=%v fastRetained=%d retained=%d",
			d.Closed(), d.fast != nil, d.fastRetained, d.work.retained)
	}
	if got := budget.Stats().ExternalBytes; got < base {
		t.Fatalf("caller base prematurely refunded: %d < %d", got, base)
	}

	// 2) Tight budget: bounded decoder fits, fast decoder does not -> constructor
	// deterministically refuses with ErrCOWCapacity and refunds all retained bytes.
	budget2, lease2, base2 := cowBoundedTestOwner(t, 1<<20, 1<<20)
	stats := budget2.Stats()
	headroom := budget2.Limits().MaxInFlightBytes - stats.ReservedBytes
	// Leave enough room for bounded control+dict (~160 KiB) but less than bounded + fastCharge (~420 KiB).
	const keepHeadroom = 200 << 10
	if headroom > keepHeadroom {
		blocker, err := budget2.AcquireExternal(headroom - keepHeadroom)
		if err != nil {
			t.Fatal(err)
		}
		defer blocker.Close()
	}
	d2, err := NewCOWBoundedDecoder(id, def, &def, 1<<20, 1<<20, 1<<20, lease2, base2)
	if d2 != nil || !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("tight-budget constructor: d=%v err=%v, want ErrCOWCapacity", d2 != nil, err)
	}
}

func TestCOWBoundedDecoderDictFastPathRejectsOverlap(t *testing.T) {
	samples := make([][]byte, 16)
	for i := range samples {
		samples[i] = bytes.Repeat([]byte("overlap-guard-dict-payload-with-extra-width"), 128)
		samples[i][0] = byte(i)
	}
	def, err := buildBenchDict(521, samples)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(def)
	id := binary.BigEndian.Uint64(digest[:8])
	_, lease, base := cowBoundedTestOwner(t, 1<<20, 1<<20)
	d, err := NewCOWBoundedDecoder(id, def, &def, 1<<20, 1<<20, 1<<20, lease, base)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	body, header, err := EncodeFrame(id, def, []Record{{RID: 1, Value: samples[0]}})
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, payload, err := DecodeFrame(body)
	if err != nil {
		t.Fatal(err)
	}
	// Shared backing buffer where payload and dst overlap.
	buf := make([]byte, max(len(payload), len(samples[0])))
	copy(buf, payload)
	if _, err := d.Decode(header, buf[:len(payload)], buf[:len(samples[0])]); err == nil {
		t.Fatal("overlapping payload/dst accepted")
	}
}

func TestDictCodecCacheLockFreeSnapshotAndEviction(t *testing.T) {
	samplesA := make([][]byte, 16)
	samplesB := make([][]byte, 16)
	for i := range samplesA {
		samplesA[i] = bytes.Repeat([]byte("dict-snapshot-alpha-payload-with-extra-width"), 128)
		samplesA[i][0] = byte(i)
		samplesB[i] = bytes.Repeat([]byte("dict-snapshot-beta-payload-with-extra-width"), 128)
		samplesB[i][0] = byte(i)
	}
	dictA, err := buildBenchDict(601, samplesA)
	if err != nil {
		t.Fatal(err)
	}
	dictB, err := buildBenchDict(602, samplesB)
	if err != nil {
		t.Fatal(err)
	}
	const idA, idB = 900001, 900002
	t.Cleanup(func() { EvictDictCodecs([]uint64{idA, idB}) })

	eA := getDictCodecs(idA, dictA)
	eB := getDictCodecs(idB, dictB)
	if eA == nil || eB == nil {
		t.Fatalf("getDictCodecs returned nil: eA=%v eB=%v", eA != nil, eB != nil)
	}
	// Both distinct dictIDs must remain simultaneously present in lock-free snapshot.
	snap := dictCodecsSnap.Load()
	if snap == nil || snap.byID[idA] != eA || snap.byID[idB] != eB {
		t.Fatalf("snapshot missing concurrent dict entries: snap=%v", snap != nil)
	}
	if gotA := getCachedDictDecoder(idA); gotA != eA {
		t.Fatalf("getCachedDictDecoder(idA) mismatch")
	}
	if gotB := getCachedDictDecoder(idB); gotB != eB {
		t.Fatalf("getCachedDictDecoder(idB) mismatch")
	}
	EvictDictCodecs([]uint64{idA})
	snapAfter := dictCodecsSnap.Load()
	if snapAfter == nil || snapAfter.byID[idA] != nil || snapAfter.byID[idB] != eB {
		t.Fatalf("EvictDictCodecs did not update snapshot cleanly")
	}
}

func TestCOWBoundedDecoderBlockZSTDFastPathAndBudgetRefusal(t *testing.T) {
	want := bytes.Repeat([]byte(`{"_id":"doc-0001","city":"austin","age":42}`), 128)
	payload, err := encodeBlockPayload(BlockCodecZSTD, want, nil)
	if err != nil {
		t.Fatalf("encodeBlockPayload: %v", err)
	}
	frame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, K: 1, Reserved: byte(BlockCodecZSTD)}

	// Normal budget: dictionary-less BlockCodecZSTD activates d.fast.
	budget, lease, base := cowBoundedTestOwner(t, 1<<20, 1<<20)
	d, err := NewCOWBoundedDecoder(0, nil, nil, 1<<20, 1<<20, 1<<20, lease, base)
	if err != nil {
		t.Fatalf("NewCOWBoundedDecoder(0): %v", err)
	}
	if d.fast == nil || d.fastRetained == 0 {
		d.Close()
		t.Fatalf("expected BlockCodecZSTD fast decoder active, got fast=%v retained=%d", d.fast != nil, d.fastRetained)
	}
	got, err := d.Decode(frame, payload, make([]byte, len(want)))
	if err != nil || !bytes.Equal(got, want) {
		d.Close()
		t.Fatalf("fast BlockCodecZSTD decode mismatch: err=%v len=%d/%d", err, len(got), len(want))
	}
	d.Close()

	// Tight budget: cannot fit cowFastDecoderFixedRetentionBytes; refuses with
	// ErrCOWCapacity uniformly with dictionary decoders and releases its charge.
	stats := budget.Stats()
	headroom := budget.Limits().MaxInFlightBytes - stats.ReservedBytes
	const tightMargin = 128 << 10
	var blocker *memtable.COWExternalLease
	if headroom > tightMargin {
		blocker, err = budget.AcquireExternal(headroom - tightMargin)
		if err != nil {
			t.Fatalf("AcquireExternal: %v", err)
		}
	}
	dTight, err := NewCOWBoundedDecoder(0, nil, nil, 64<<10, 64<<10, 64<<10, lease, base)
	if !errors.Is(err, memtable.ErrCOWCapacity) || dTight != nil {
		if dTight != nil {
			dTight.Close()
		}
		if blocker != nil {
			blocker.Close()
		}
		t.Fatalf("NewCOWBoundedDecoder(0) tight budget: got (%v, %v), want (nil, ErrCOWCapacity)", dTight, err)
	}
	if blocker != nil {
		blocker.Close()
	}
	// After pressure clears, construction and fast decode succeed again.
	dRetry, err := NewCOWBoundedDecoder(0, nil, nil, 64<<10, 64<<10, 64<<10, lease, base)
	if err != nil {
		t.Fatalf("NewCOWBoundedDecoder(0) retry after pressure: %v", err)
	}
	defer dRetry.Close()
	if dRetry.fast == nil || dRetry.fastRetained == 0 {
		t.Fatalf("expected BlockCodecZSTD fast decoder active after retry")
	}
	gotRetry, err := dRetry.Decode(frame, payload, make([]byte, len(want)))
	if err != nil || !bytes.Equal(gotRetry, want) {
		t.Fatalf("retry BlockCodecZSTD decode mismatch: err=%v len=%d/%d", err, len(gotRetry), len(want))
	}
}

func TestCOWBoundedDecoderByteSplit4BudgetAndLimits(t *testing.T) {
	// Structured 64 KiB u32 array with zero high bytes so ByteSplit4 compresses
	// multiple planes cleanly.
	want := make([]byte, 64<<10)
	for i := 0; i < len(want); i += 4 {
		binary.LittleEndian.PutUint32(want[i:i+4], uint32(i/4))
	}
	payload, err := encodeByteSplit4PayloadWithScratch(want, nil, false, nil)
	if err != nil {
		t.Fatalf("encodeByteSplit4PayloadWithScratch: %v", err)
	}
	frame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, K: 1, Reserved: byte(BlockCodecZSTDByteSplit4)}

	// 1. Both fast and bounded-stepping paths decode accurately and refund scratch.
	budget, lease, base := cowBoundedTestOwner(t, 256<<10, 256<<10)
	d, err := NewCOWBoundedDecoder(0, nil, nil, 256<<10, 256<<10, 256<<10, lease, base)
	if err != nil {
		t.Fatalf("NewCOWBoundedDecoder: %v", err)
	}
	defer d.Close()

	beforeFast := d.work.retained
	dst := make([]byte, len(want))
	got, err := d.Decode(frame, payload, dst)
	if err != nil || !bytes.Equal(got, want) || &got[0] != &dst[0] {
		t.Fatalf("fast ByteSplit4 decode: err=%v equal=%v", err, bytes.Equal(got, want))
	}
	if d.work.retained != beforeFast {
		t.Fatalf("fast ByteSplit4 leaked retained bytes: before=%d after=%d", beforeFast, d.work.retained)
	}

	// Overlapping dst and payload also decodes cleanly and refunds scratch.
	overlapBuf := make([]byte, len(want))
	copy(overlapBuf, payload)
	gotOverlap, err := d.Decode(frame, overlapBuf[:len(payload)], overlapBuf)
	if err != nil || !bytes.Equal(gotOverlap, want) || &gotOverlap[0] != &overlapBuf[0] {
		t.Fatalf("overlap ByteSplit4 decode: err=%v equal=%v", err, bytes.Equal(gotOverlap, want))
	}
	if d.work.retained != beforeFast {
		t.Fatalf("overlap ByteSplit4 leaked retained bytes: before=%d after=%d", beforeFast, d.work.retained)
	}

	// Disable d.fast to exercise the bounded stepping decoder path too.
	if d.fast != nil {
		d.fast.Close()
		d.fast = nil
		if d.fastRetained > 0 {
			d.work.Release(d.fastRetained)
			d.fastRetained = 0
		}
	}
	gotStep, err := d.Decode(frame, payload, make([]byte, len(want)))
	if err != nil || !bytes.Equal(gotStep, want) {
		t.Fatalf("stepping ByteSplit4 decode: err=%v equal=%v", err, bytes.Equal(gotStep, want))
	}
	d.Close()

	// 2. Budget exhaustion must refuse plane scratch admission through the existing
	// COW receipt rather than allocating uncharged scratch.
	dTight, err := NewCOWBoundedDecoder(0, nil, nil, 256<<10, 256<<10, 256<<10, lease, base)
	if err != nil {
		t.Fatalf("NewCOWBoundedDecoder(tight): %v", err)
	}
	defer dTight.Close()
	stats := budget.Stats()
	headroom := budget.Limits().MaxInFlightBytes - stats.ReservedBytes
	blocker, err := budget.AcquireExternal(headroom - 1024)
	if err != nil {
		t.Fatalf("AcquireExternal: %v", err)
	}
	_, err = dTight.Decode(frame, payload, make([]byte, len(want)))
	blocker.Close()
	if !errors.Is(err, memtable.ErrCOWCapacity) || !dTight.Closed() || dTight.work.retained != 0 {
		t.Fatalf("ByteSplit4 budget refusal custody: closed=%v retained=%d err=%v", dTight.Closed(), dTight.work.retained, err)
	}

	// 3. Owner windowCap limit must be enforced on compressed ByteSplit4 planes
	// (not bypassed via a global decoder).
	planeLen := 8 << 10
	plane0 := make([]byte, planeLen)
	for i := range plane0 {
		plane0[i] = byte((i * 31) ^ (i >> 3))
	}
	// Repeat a block at distance 4096 (> windowCap=1024) so the ZSTD frame requires >1024B window.
	copy(plane0[4096:], plane0[:4096])
	encBigWin, err := zstd.NewWriter(nil, zstd.WithWindowSize(64<<10), zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderCRC(false))
	if err != nil {
		t.Fatal(err)
	}
	compPlane0 := encBigWin.EncodeAll(plane0, nil)
	encBigWin.Close()

	rawLen := planeLen * 4
	var crafted []byte
	crafted = append(crafted, 0x01) // only plane 0 compressed, rot1=false
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(compPlane0)))
	crafted = append(crafted, lenBuf[:]...)
	crafted = append(crafted, compPlane0...)
	crafted = append(crafted, make([]byte, planeLen*3)...) // planes 1..3 uncompressed

	_, leaseSmallWin, baseSmallWin := cowBoundedTestOwner(t, uint64(rawLen), uint64(len(crafted)))
	dSmallWin, err := NewCOWBoundedDecoder(0, nil, nil, uint64(rawLen), uint64(len(crafted)), 1024, leaseSmallWin, baseSmallWin)
	if err != nil {
		t.Fatalf("NewCOWBoundedDecoder(smallWin): %v", err)
	}
	defer dSmallWin.Close()
	if _, err := dSmallWin.Decode(frame, crafted, make([]byte, rawLen)); err == nil {
		t.Fatal("expected ByteSplit4 decode to reject plane exceeding owner windowCap=1024")
	}
	if !dSmallWin.Closed() || dSmallWin.work.retained != 0 {
		t.Fatalf("smallWin failure custody: closed=%v retained=%d", dSmallWin.Closed(), dSmallWin.work.retained)
	}
}
