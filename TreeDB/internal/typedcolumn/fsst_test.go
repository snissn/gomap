package typedcolumn

import (
	"bytes"
	"fmt"
	"testing"
)

func TestFSSTRoundTripAndCompression(t *testing.T) {
	urls := make([][]byte, 2000)
	for i := range urls {
		urls[i] = []byte(fmt.Sprintf("https://www.google.com/search?q=treedb+clickbench+query+%d&hl=en&client=safari&page=%d", i%317, i%19))
	}

	tbl := TrainFSST(urls)
	if tbl.Count == 0 {
		t.Fatal("expected non-empty FSST table")
	}

	// Verify table binary round-trip.
	rawTbl := tbl.MarshalBinary()
	decodedTbl, err := UnmarshalFSSTTable(rawTbl)
	if err != nil {
		t.Fatalf("UnmarshalFSSTTable: %v", err)
	}
	if decodedTbl != tbl {
		t.Fatal("FSST table round-trip mismatch")
	}

	ix := decodedTbl.BuildIndex()
	var encBuf, decBuf, fastBuf []byte
	rawTotal := 0
	encTotal := 0
	for i, s := range urls {
		rawTotal += len(s)
		encBuf = decodedTbl.EncodeInto(&ix, encBuf[:0], s)
		encTotal += len(encBuf)

		decBuf, err = decodedTbl.DecodeInto(decBuf[:0], encBuf)
		if err != nil {
			t.Fatalf("DecodeInto[%d]: %v", i, err)
		}
		if !bytes.Equal(decBuf, s) {
			t.Fatalf("DecodeInto[%d] mismatch: got %q want %q", i, decBuf, s)
		}
		fastBuf, err = decodedTbl.DecodeFastInto(fastBuf[:0], encBuf)
		if err != nil {
			t.Fatalf("DecodeFastInto[%d]: %v", i, err)
		}
		if !bytes.Equal(fastBuf, s) {
			t.Fatalf("DecodeFastInto[%d] mismatch: got %q want %q", i, fastBuf, s)
		}
	}

	ratio := float64(rawTotal) / float64(encTotal)
	if ratio < 2.0 {
		t.Fatalf("expected FSST URL compression ratio >= 2.0x, got %.2fx (raw=%d enc=%d)", ratio, rawTotal, encTotal)
	}
	t.Logf("FSST URL compression: raw=%d enc=%d ratio=%.2fx symbols=%d table_bytes=%d", rawTotal, encTotal, ratio, tbl.Count, len(rawTbl))
}

func TestFSSTEdgeCasesAndCorruptFailClosed(t *testing.T) {
	// Empty input & all-escape binary bytes (including 0xFF).
	var empty FSSTTable
	ix := empty.BuildIndex()
	bin := []byte{0x00, 0xff, 0xfe, 0x01, 0xff, 0xff, 0x7f}
	enc := empty.EncodeInto(&ix, nil, bin)
	dec, err := empty.DecodeInto(nil, enc)
	if err != nil || !bytes.Equal(dec, bin) {
		t.Fatalf("all-escape round-trip failed: err=%v got=%x want=%x", err, dec, bin)
	}
	fast, err := empty.DecodeFastInto(nil, enc)
	if err != nil || !bytes.Equal(fast, bin) {
		t.Fatalf("all-escape fast round-trip failed: err=%v got=%x want=%x", err, fast, bin)
	}

	// Truncated escape fails closed.
	if _, err := empty.DecodeInto(nil, []byte{FSSTEscape}); err == nil {
		t.Fatal("expected error on truncated escape in DecodeInto")
	}
	if _, err := empty.DecodeFastInto(nil, []byte{FSSTEscape}); err == nil {
		t.Fatal("expected error on truncated escape in DecodeFastInto")
	}
	// Out-of-range symbol code fails closed.
	if _, err := empty.DecodeInto(nil, []byte{0}); err == nil {
		t.Fatal("expected error on out-of-range code in DecodeInto")
	}
	if _, err := UnmarshalFSSTTable(nil); err == nil {
		t.Fatal("expected error on empty FSST table bytes")
	}
}

func BenchmarkFSSTDecodeURLs(b *testing.B) {
	urls := make([][]byte, 1024)
	totalBytes := int64(0)
	for i := range urls {
		urls[i] = []byte(fmt.Sprintf("https://www.google.com/search?q=treedb+clickbench+query+%d&hl=en&client=safari&page=%d", i%317, i%19))
		totalBytes += int64(len(urls[i]))
	}
	tbl := TrainFSST(urls)
	ix := tbl.BuildIndex()
	encoded := make([][]byte, len(urls))
	for i, s := range urls {
		encoded[i] = tbl.EncodeInto(&ix, nil, s)
	}

	b.Run("DecodeFastInto", func(b *testing.B) {
		var dst []byte
		b.SetBytes(totalBytes)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, enc := range encoded {
				var err error
				dst, err = tbl.DecodeFastInto(dst[:0], enc)
				if err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
