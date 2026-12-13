package commitlog

import (
	"encoding/binary"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crc"
)

func TestFixedWALFooterGF2CRCDiff_ExactAndCorruptionDetection(t *testing.T) {
	rng := rand.New(rand.NewSource(1337))
	var header, footer [fixedWALWitnessSize]byte
	for i := 0; i < 1000; i++ {
		copy(header[:8], fixedWALExtentMagic[:])
		for j := 8; j < 76; j++ {
			header[j] = byte(rng.Intn(256))
		}
		clear(header[76:92])
		headerCRC := crc.Checksum(header[:92])
		binary.LittleEndian.PutUint32(header[92:96], headerCRC)

		copy(footer[:], header[:])
		copy(footer[:8], fixedWALEndMagic[:])
		wantFooterCRC := crc.Checksum(footer[:92])
		gotFooterCRC := headerCRC ^ fixedWALExtentToEndMagicCRCDiff
		if gotFooterCRC != wantFooterCRC {
			t.Fatalf("iter %d: xor footer CRC=0x%08x want 0x%08x", i, gotFooterCRC, wantFooterCRC)
		}
		binary.LittleEndian.PutUint32(footer[92:96], gotFooterCRC)
		if !validFixedWALFooterForHeader(header[:], footer[:]) {
			t.Fatalf("iter %d: validFixedWALFooterForHeader rejected valid footer", i)
		}

		// Flip a single bit in magic, body, and CRC and ensure each is rejected.
		for _, pos := range []int{0, 7, 8, 40, 75, 91, 92, 95} {
			footer[pos] ^= 1 << uint(pos%8)
			if validFixedWALFooterForHeader(header[:], footer[:]) {
				t.Fatalf("iter %d: validFixedWALFooterForHeader accepted corrupted byte %d", i, pos)
			}
			footer[pos] ^= 1 << uint(pos%8)
		}
	}
}

func TestJournalOwnerLockFreeFastNext_ConcurrentStressAndBoundaries(t *testing.T) {
	// 1. Concurrent reserveLSN + NextLSN + AppendedLSN + reserveLSNRange under -race.
	dir := t.TempDir()
	owner, err := AcquireJournalOwnerWithOptions(dir, JournalOwnerOptions{InitialLSN: 10})
	if err != nil {
		t.Fatalf("AcquireJournalOwnerWithOptions: %v", err)
	}
	const workers = 8
	const perWorker = 500
	results := make([][]uint64, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			got := make([]uint64, 0, perWorker)
			for i := 0; i < perWorker; i++ {
				if i%50 == 0 {
					first, last, err := owner.reserveLSNRange(2)
					if err != nil {
						t.Errorf("worker %d reserveLSNRange: %v", id, err)
						return
					}
					got = append(got, first, last)
					_ = owner.nextLSNValue(true)
					_ = owner.appendedLSNValue()
					continue
				}
				lsn, err := owner.reserveLSN()
				if err != nil {
					t.Errorf("worker %d reserveLSN: %v", id, err)
					return
				}
				got = append(got, lsn)
			}
			results[id] = got
		}(w)
	}
	wg.Wait()

	seen := make(map[uint64]struct{}, workers*perWorker)
	var maxLSN uint64
	for _, slice := range results {
		for _, lsn := range slice {
			if _, dup := seen[lsn]; dup {
				t.Fatalf("duplicate LSN %d", lsn)
			}
			seen[lsn] = struct{}{}
			if lsn > maxLSN {
				maxLSN = lsn
			}
		}
	}
	wantCount := uint64(len(seen))
	if maxLSN != 10+wantCount {
		t.Fatalf("maxLSN=%d want %d (gaps detected)", maxLSN, 10+wantCount)
	}
	if got := owner.nextLSNValue(true); got != maxLSN+1 {
		t.Fatalf("nextLSN=%d want %d", got, maxLSN+1)
	}
	if got := owner.appendedLSNValue(); got != maxLSN {
		t.Fatalf("appendedLSN=%d want %d", got, maxLSN)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := owner.reserveLSN(); err == nil {
		t.Fatalf("expected error reserving from closed owner")
	}
	if got := owner.nextLSNValue(true); got != 0 {
		t.Fatalf("closed owner nextLSN(requireOpen=true)=%d want 0", got)
	}

	// 2. MaxUint64 boundary exhaustion + tail rollback + retry.
	dir2 := t.TempDir()
	owner2, err := AcquireJournalOwnerWithOptions(dir2, JournalOwnerOptions{InitialLSN: ^uint64(0) - 3})
	if err != nil {
		t.Fatalf("AcquireJournalOwnerWithOptions max boundary: %v", err)
	}
	defer func() { _ = owner2.Close() }()
	for want := ^uint64(0) - 2; ; want++ {
		got, err := owner2.reserveLSN()
		if err != nil {
			t.Fatalf("reserveLSN want=%d err=%v", want, err)
		}
		if got != want {
			t.Fatalf("reserveLSN got=%d want=%d", got, want)
		}
		if want == ^uint64(0) {
			break
		}
	}
	if _, err := owner2.reserveLSN(); err == nil {
		t.Fatalf("expected exhausted error after MaxUint64")
	}
	if err := owner2.rollbackReservedLSN(^uint64(0)); err != nil {
		t.Fatalf("rollback MaxUint64: %v", err)
	}
	if got, err := owner2.reserveLSN(); err != nil || got != ^uint64(0) {
		t.Fatalf("retry MaxUint64 got=%d err=%v", got, err)
	}
}

func TestFixedWALTailZeroed_DirtyTailStaysFalseUntilCleared(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed WAL creation unsupported on this platform")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "commit-l0-000001.log")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	state, err := initializeFixedWAL(&f, fixedWALDefaultCapacity, nil)
	if err != nil {
		_ = f.Close()
		t.Fatalf("initializeFixedWAL: %v", err)
	}
	if !state.tailZeroed {
		_ = f.Close()
		t.Fatalf("fresh initialized fixed WAL should have tailZeroed=true")
	}
	// Simulate an interrupted relaxed tail at relaxedFrontier = fixedWALHeaderSize.
	var frontierBuf [8]byte
	binary.LittleEndian.PutUint64(frontierBuf[:], uint64(fixedWALHeaderSize))
	if _, err := f.WriteAt(frontierBuf[:], fixedWALRelaxedFrontierOffset); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt frontier: %v", err)
	}
	if _, err := f.WriteAt([]byte{0xDE, 0xAD, 0xBE, 0xEF}, fixedWALHeaderSize); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt dirty tail: %v", err)
	}
	loaded, _, err := loadFixedWAL(f)
	if err != nil {
		_ = f.Close()
		t.Fatalf("loadFixedWAL: %v", err)
	}
	if !loaded.dirtyRelaxedTail || loaded.tailZeroed {
		_ = f.Close()
		t.Fatalf("dirty relaxed tail: dirty=%v tailZeroed=%v want true, false", loaded.dirtyRelaxedTail, loaded.tailZeroed)
	}
	if err := loaded.clearDirtyRelaxedTail(f); err != nil {
		_ = f.Close()
		t.Fatalf("clearDirtyRelaxedTail: %v", err)
	}
	if loaded.dirtyRelaxedTail || !loaded.tailZeroed {
		_ = f.Close()
		t.Fatalf("after clearDirtyRelaxedTail: dirty=%v tailZeroed=%v want false, true", loaded.dirtyRelaxedTail, loaded.tailZeroed)
	}
	_ = f.Close()
}

func BenchmarkCommandJournalPointAppendRelaxed(b *testing.B) {
	if !FixedWALCreationSupported() {
		b.Skip("fixed WAL creation unsupported on this platform")
	}
	dir := b.TempDir()
	j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes:     64 << 20,
		CaptureStableResources: true,
	})
	if err != nil {
		b.Fatalf("openFixedTestCommandJournal: %v", err)
	}
	defer func() { _ = j.Close() }()
	key := []byte("varlen/key/000001")
	val := make([]byte, 128)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			CommandDurabilityRelaxed, 0, RawKVOpSet, key, val, uint64(i+1),
			true, false, nil, nil,
		); err != nil {
			b.Fatalf("append %d: %v", i, err)
		}
	}
}
