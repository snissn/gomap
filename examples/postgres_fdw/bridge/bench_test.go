//go:build postgres_fdw && cgo

package main

import (
	"encoding/binary"
	"testing"
)

func seedBenchStore(b *testing.B, rows, buckets, payloadBytes int) {
	b.Helper()
	dir := b.TempDir()
	if locked, err := callFdwOpen(dir, true); err != nil || locked {
		b.Fatalf("seed open: locked=%v err=%v", locked, err)
	}
	payload := make([]byte, payloadBytes)
	for i := range payload {
		payload[i] = byte((i*17 + 5) & 0xff)
	}
	batch := newInsertBatchBuf(64)
	payloads := make([][]byte, 64)
	for i := range payloads {
		payloads[i] = make([]byte, payloadBytes)
		copy(payloads[i], payload)
	}
	for start := 0; start < rows; start += 64 {
		n := min(64, rows-start)
		for i := 0; i < n; i++ {
			id := int64(start + i)
			if payloadBytes >= 8 {
				binary.BigEndian.PutUint64(payloads[i][:8], uint64(id))
			}
			batch.set(i, id, id%int64(buckets), payloads[i])
		}
		if dup, err := batch.exec(n); err != nil || dup {
			b.Fatalf("seed batch at %d: dup=%v err=%v", start, dup, err)
		}
		if (start/64)%16 == 15 || start+n == rows {
			if err := callFdwEnd(true, true); err != nil {
				b.Fatalf("seed commit: %v", err)
			}
			if start+n < rows {
				if err := callFdwBeginWrite(); err != nil {
					b.Fatalf("seed next write: %v", err)
				}
			}
		}
	}
}

func BenchmarkBridge_NoopControl(b *testing.B) {
	dst := make([]byte, 128)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		callFdwNoop(int64(i), dst)
	}
}

func benchPoint(b *testing.B, payloadBytes int) {
	const rows = 4096
	seedBenchStore(b, rows, 128, payloadBytes)
	defer func() { _ = callFdwEnd(false, false) }()

	dst := make([]byte, payloadBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := int64((i * 1009) & (rows - 1))
		present, _, n, err := callFdwPoint(id, true, dst)
		if err != nil || !present || n != payloadBytes {
			b.Fatalf("point id=%d: present=%v n=%d err=%v", id, present, n, err)
		}
	}
}

func BenchmarkBridge_Point128(b *testing.B) { benchPoint(b, 128) }
func BenchmarkBridge_Point1K(b *testing.B)  { benchPoint(b, 1024) }
func BenchmarkBridge_Point4K(b *testing.B)  { benchPoint(b, 4096) }

func benchRange16(b *testing.B, payloadBytes int) {
	const rows = 4096
	const rangeRows = 16
	seedBenchStore(b, rows, 128, payloadBytes)
	defer func() { _ = callFdwEnd(false, false) }()

	arenaBytes := max(64*1024, rangeRows*(payloadBytes+16))
	buf := newScanBatchBuf(scanMaxRows, arenaBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lo := int64((i * 17) % (rows - rangeRows))
		hi := lo + rangeRows - 1
		cur, err := callFdwScanOpen(primary, false, true, lo, hi, false, 0, 0)
		if err != nil {
			b.Fatalf("scan_open: %v", err)
		}
		got := 0
		for {
			cnt, need, err := buf.next(cur, true, 32)
			if err != nil || need != 0 {
				b.Fatalf("next_batch: cnt=%d need=%d err=%v", cnt, need, err)
			}
			if cnt == 0 {
				break
			}
			got += cnt
		}
		callFdwScanClose(cur)
		if got != rangeRows {
			b.Fatalf("range got %d rows, want %d", got, rangeRows)
		}
	}
}

func BenchmarkBridge_Range16_128B(b *testing.B) { benchRange16(b, 128) }
func BenchmarkBridge_Range16_4K(b *testing.B)   { benchRange16(b, 4096) }

func benchSecondary32(b *testing.B, fetchPayload bool) {
	const rows = 4096
	const buckets = 128 // 32 rows per bucket
	const payloadBytes = 128
	seedBenchStore(b, rows, buckets, payloadBytes)
	defer func() { _ = callFdwEnd(false, false) }()

	arenaBytes := 0
	if fetchPayload {
		arenaBytes = 64 * 1024
	}
	buf := newScanBatchBuf(scanMaxRows, arenaBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bucket := int64(i & (buckets - 1))
		cur, err := callFdwScanOpen(secondary, false, true, bucket, bucket, false, 0, 0)
		if err != nil {
			b.Fatalf("scan_open: %v", err)
		}
		got := 0
		for {
			cnt, need, err := buf.next(cur, fetchPayload, 64)
			if err != nil || need != 0 {
				b.Fatalf("next_batch: cnt=%d need=%d err=%v", cnt, need, err)
			}
			if cnt == 0 {
				break
			}
			got += cnt
		}
		callFdwScanClose(cur)
		if got != rows/buckets {
			b.Fatalf("secondary got %d rows, want %d", got, rows/buckets)
		}
	}
}

func BenchmarkBridge_Secondary32_KeyOnly(b *testing.B) { benchSecondary32(b, false) }
func BenchmarkBridge_Secondary32_Full(b *testing.B)    { benchSecondary32(b, true) }

func BenchmarkBridge_Update128(b *testing.B) {
	const rows = 4096
	const payloadBytes = 128
	seedBenchStore(b, rows, 128, payloadBytes)
	defer func() { _ = callFdwEnd(false, false) }()

	dst := make([]byte, payloadBytes)
	payload := make([]byte, payloadBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := int64((i * 1009) & (rows - 1))
		bucket := id % 128
		binary.BigEndian.PutUint64(payload[:8], uint64(i))
		if err := callFdwBeginWrite(); err != nil {
			b.Fatalf("begin_write: %v", err)
		}
		present, _, _, err := callFdwPoint(id, false, dst)
		if err != nil || !present {
			b.Fatalf("point before update: present=%v err=%v", present, err)
		}
		if dup, err := callFdwMutate(2, id, bucket, payload); err != nil || dup {
			b.Fatalf("mutate update: dup=%v err=%v", dup, err)
		}
		if err := callFdwEnd(true, true); err != nil {
			b.Fatalf("commit: %v", err)
		}
	}
}

func BenchmarkBridge_InsertBatch128(b *testing.B) {
	const batchRows = 64
	const payloadBytes = 128
	dir := b.TempDir()
	if locked, err := callFdwOpen(dir, false); err != nil || locked {
		b.Fatalf("open: locked=%v err=%v", locked, err)
	}
	defer func() { _ = callFdwEnd(false, false) }()

	batch := newInsertBatchBuf(batchRows)
	payloads := make([][]byte, batchRows)
	for i := range payloads {
		payloads[i] = make([]byte, payloadBytes)
		payloads[i][0] = byte(i)
	}
	nextID := int64(1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := callFdwBeginWrite(); err != nil {
			b.Fatalf("begin_write: %v", err)
		}
		for j := 0; j < batchRows; j++ {
			id := nextID
			nextID++
			binary.BigEndian.PutUint64(payloads[j][:8], uint64(id))
			batch.set(j, id, id%128, payloads[j])
		}
		if dup, err := batch.exec(batchRows); err != nil || dup {
			b.Fatalf("insert batch: dup=%v err=%v", dup, err)
		}
		if err := callFdwEnd(true, true); err != nil {
			b.Fatalf("commit: %v", err)
		}
	}
}
