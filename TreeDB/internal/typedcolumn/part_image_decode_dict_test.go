package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
)

func buildDenseDictBlockForTest(entries []string) []byte {
	total := len(entries) * 4
	for _, s := range entries {
		total += len(s)
	}
	buf := make([]byte, 0, total)
	var lenBuf [4]byte
	for _, s := range entries {
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(s)))
		buf = append(buf, lenBuf[:]...)
		buf = append(buf, s...)
	}
	return buf
}

func TestDecodeIndexedDenseColumnBlockForMode_FlatAndForwardParity(t *testing.T) {
	entries := []string{
		"",
		"alpha",
		"beta-001",
		"gamma/with/path/segment",
		"utf8-日本語-🚀",
		"zeta",
	}
	block := buildDenseDictBlockForTest(entries)

	// FlatValuesByCode only
	outFlat := DecodedDictionaries{
		Forward:          make(map[string]map[string]int64),
		Reverse:          make(map[string]map[int64]string),
		ValuesByCode:     make(map[string][]string),
		FlatValuesByCode: make(map[string]FlatDictionary),
	}
	if err := decodeIndexedDenseColumnBlockForMode("col", block, len(entries), DictionaryDecodeMode{FlatValuesByCode: true}, &outFlat); err != nil {
		t.Fatalf("decode flat: %v", err)
	}
	flat := outFlat.FlatValuesByCode["col"]
	if flat.Len() != len(entries) {
		t.Fatalf("flat.Len()=%d want %d", flat.Len(), len(entries))
	}
	if _, ok := outFlat.ValuesByCode["col"]; ok {
		t.Fatalf("expected ValuesByCode to be omitted when only FlatValuesByCode requested")
	}
	for i, want := range entries {
		got := string(flat.Arena[flat.Offsets[i]:flat.Offsets[i+1]])
		if got != want {
			t.Fatalf("flat[%d]=%q want %q", i, got, want)
		}
	}

	// Combined FlatValuesByCode + Forward + Reverse + ValuesByCode
	outAll := DecodedDictionaries{
		Forward:          make(map[string]map[string]int64),
		Reverse:          make(map[string]map[int64]string),
		ValuesByCode:     make(map[string][]string),
		FlatValuesByCode: make(map[string]FlatDictionary),
	}
	if err := decodeIndexedDenseColumnBlockForMode("col", block, len(entries), DictionaryDecodeMode{
		Forward:          true,
		Reverse:          true,
		ValuesByCode:     true,
		FlatValuesByCode: true,
	}, &outAll); err != nil {
		t.Fatalf("decode all: %v", err)
	}
	for i, want := range entries {
		if got := outAll.ValuesByCode["col"][i]; got != want {
			t.Fatalf("ValuesByCode[%d]=%q want %q", i, got, want)
		}
		if code, ok := outAll.Forward["col"][want]; !ok || code != int64(i) {
			t.Fatalf("Forward[%q]=%d,%v want %d,true", want, code, ok, i)
		}
		if got, ok := outAll.Reverse["col"][int64(i)]; !ok || got != want {
			t.Fatalf("Reverse[%d]=%q,%v want %q,true", i, got, ok, want)
		}
		f := outAll.FlatValuesByCode["col"]
		if got := string(f.Arena[f.Offsets[i]:f.Offsets[i+1]]); got != want {
			t.Fatalf("all flat[%d]=%q want %q", i, got, want)
		}
	}
}

func TestDecodeIndexedDenseColumnBlockForMode_DuplicateAndCorruptionErrors(t *testing.T) {
	// Duplicate entry must fail when Forward is enabled.
	dupBlock := buildDenseDictBlockForTest([]string{"a", "b", "a"})
	out := DecodedDictionaries{
		Forward:          make(map[string]map[string]int64),
		Reverse:          make(map[string]map[int64]string),
		ValuesByCode:     make(map[string][]string),
		FlatValuesByCode: make(map[string]FlatDictionary),
	}
	err := decodeIndexedDenseColumnBlockForMode("col", dupBlock, 3, DictionaryDecodeMode{Forward: true, FlatValuesByCode: true}, &out)
	if err == nil || !strings.Contains(err.Error(), "duplicate dictionary value") {
		t.Fatalf("expected duplicate error, got %v", err)
	}

	// Truncated block (too short for headers).
	if err := decodeIndexedDenseColumnBlockForMode("col", []byte{1, 2}, 1, DictionaryDecodeMode{FlatValuesByCode: true}, &out); err == nil {
		t.Fatalf("expected truncated header error")
	}

	// Truncated payload (entry length exceeds remaining arena space).
	badLen := make([]byte, 12)
	binary.LittleEndian.PutUint32(badLen[0:4], 10)
	if err := decodeIndexedDenseColumnBlockForMode("col", badLen, 2, DictionaryDecodeMode{FlatValuesByCode: true}, &out); err == nil {
		t.Fatalf("expected truncated payload error")
	}

	// Trailing bytes after valid entries.
	valid := buildDenseDictBlockForTest([]string{"x", "y"})
	withTrailing := append(append([]byte(nil), valid...), 0x99)
	if err := decodeIndexedDenseColumnBlockForMode("col", withTrailing, 2, DictionaryDecodeMode{FlatValuesByCode: true}, &out); err == nil || !strings.Contains(err.Error(), "trailing") {
		t.Fatalf("expected trailing bytes error, got %v", err)
	}
}

func BenchmarkDecodeIndexedDenseColumnBlock(b *testing.B) {
	const n = 32768
	entries := make([]string, n)
	for i := range entries {
		entries[i] = fmt.Sprintf("https://cdn.example.org/p/%02d/item-%06d.html?q=%d", i%32, i, i%997)
	}
	block := buildDenseDictBlockForTest(entries)

	b.Run("FlatValuesByCode", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(block)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := DecodedDictionaries{
				FlatValuesByCode: make(map[string]FlatDictionary, 1),
			}
			if err := decodeIndexedDenseColumnBlockForMode("url", block, n, DictionaryDecodeMode{FlatValuesByCode: true}, &out); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ValuesByCode", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(block)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := DecodedDictionaries{
				ValuesByCode: make(map[string][]string, 1),
			}
			if err := decodeIndexedDenseColumnBlockForMode("url", block, n, DictionaryDecodeMode{ValuesByCode: true}, &out); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ForwardAndFlat", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(block)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := DecodedDictionaries{
				Forward:          make(map[string]map[string]int64, 1),
				FlatValuesByCode: make(map[string]FlatDictionary, 1),
			}
			if err := decodeIndexedDenseColumnBlockForMode("url", block, n, DictionaryDecodeMode{Forward: true, FlatValuesByCode: true}, &out); err != nil {
				b.Fatal(err)
			}
		}
	})
}
