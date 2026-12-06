package node

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

// scalarSearchLeafPlainReference mirrors the scalar binary search in SearchLeaf.
func scalarSearchLeafPlainReference(n *Node, key []byte) (uint16, bool, error) {
	data := n.data
	count := int(n.Count())
	i, j := 0, count
	for i < j {
		h := int(uint(i+j) >> 1)
		dirOff := NodeHeaderSize + h*2
		if dirOff+2 > len(data) {
			return 0, false, ErrCorruptedNode
		}
		ptr := int(getUint16(data[dirOff : dirOff+2]))
		if ptr < NodeHeaderSize || ptr+7 > len(data) {
			return 0, false, ErrCorruptedNode
		}
		keyLen := int(getUint16(data[ptr : ptr+2]))
		keyPtr := ptr + 7
		if keyPtr+keyLen > len(data) {
			return 0, false, ErrCorruptedNode
		}
		if bytes.Compare(data[keyPtr:keyPtr+keyLen], key) < 0 {
			i = h + 1
		} else {
			j = h
		}
	}
	if i < count {
		dirOff := NodeHeaderSize + i*2
		if dirOff+2 > len(data) {
			return 0, false, ErrCorruptedNode
		}
		ptr := int(getUint16(data[dirOff : dirOff+2]))
		if ptr < NodeHeaderSize || ptr+7 > len(data) {
			return 0, false, ErrCorruptedNode
		}
		keyLen := int(getUint16(data[ptr : ptr+2]))
		keyPtr := ptr + 7
		if keyPtr+keyLen > len(data) {
			return 0, false, ErrCorruptedNode
		}
		if bytes.Equal(data[keyPtr:keyPtr+keyLen], key) {
			return uint16(i), true, nil
		}
	}
	return uint16(i), false, nil
}

// scalarSearchLeafColumnarV2Reference mirrors the scalar binary search in searchLeafColumnarV2.
func scalarSearchLeafColumnarV2Reference(n *Node, key []byte) (uint16, bool, error) {
	count := int(n.Count())
	if count == 0 {
		return 0, false, nil
	}
	data := n.data
	keyDirStart, _, _, _, headerEnd := n.leafColumnarV2MetaOffsets(uint16(count))
	if headerEnd > len(data) {
		return 0, false, ErrCorruptedNode
	}
	keyAt := func(idx int) ([]byte, error) {
		if idx < 0 || idx >= count {
			return nil, ErrCorruptedNode
		}
		keyOff := keyDirStart + idx*2
		nextKeyOff := keyOff + 2
		if nextKeyOff > len(data) {
			return nil, ErrCorruptedNode
		}
		keyStart := int(getUint16(data[keyOff : keyOff+2]))
		keyEnd := len(data)
		if idx+1 < count {
			if nextKeyOff+2 > len(data) {
				return nil, ErrCorruptedNode
			}
			keyEnd = int(getUint16(data[nextKeyOff : nextKeyOff+2]))
		}
		if keyStart < headerEnd || keyEnd < keyStart || keyEnd > len(data) {
			return nil, ErrCorruptedNode
		}
		return data[keyStart:keyEnd], nil
	}
	i, j := 0, count
	for i < j {
		h := int(uint(i+j) >> 1)
		k, err := keyAt(h)
		if err != nil {
			return 0, false, err
		}
		if bytes.Compare(k, key) < 0 {
			i = h + 1
		} else {
			j = h
		}
	}
	if i < count {
		k, err := keyAt(i)
		if err != nil {
			return 0, false, err
		}
		if bytes.Equal(k, key) {
			return uint16(i), true, nil
		}
	}
	return uint16(i), false, nil
}

func buildBE8Leaf(t *testing.T, bufSize int, opts BuilderOptions, keys []uint64) *Node {
	t.Helper()
	buf := make([]byte, bufSize)
	b := NewBuilderWithOptions(buf, page.PageTypeLeaf, opts)
	b.SetPageID(1)
	var k [8]byte
	for i, kv := range keys {
		binary.BigEndian.PutUint64(k[:], kv)
		if err := b.AddLeafEntry(k[:], []byte{byte(i)}, FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry(%d): %v", i, err)
		}
	}
	return b.Finish()
}

func TestSearchLeafBE8Asm_Counts0To512(t *testing.T) {
	// Test a dense set of counts including 0..40, powers of 2 +/- 1, and up to 512.
	counts := make([]int, 0, 128)
	for c := 0; c <= 40; c++ {
		counts = append(counts, c)
	}
	for _, c := range []int{48, 63, 64, 65, 96, 127, 128, 129, 192, 255, 256, 257, 384, 511, 512} {
		counts = append(counts, c)
	}

	shapes := []struct {
		name     string
		opts     BuilderOptions
		columnar bool
	}{
		{name: "plain", opts: BuilderOptions{}, columnar: false},
		{name: "columnarV2", opts: BuilderOptions{LeafColumnar: true}, columnar: true},
		{name: "columnarV2_packed", opts: BuilderOptions{LeafColumnar: true, PackedValuePtr: true}, columnar: true},
		{name: "columnarV2_revisions", opts: BuilderOptions{LeafColumnar: true, EntryRevisions: true}, columnar: true},
	}

	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			for _, count := range counts {
				// Use a large enough page buffer so 512 entries always fit.
				bufSize := page.PageSize
				if count > 100 {
					bufSize = 32768
				}
				keys := make([]uint64, count)
				// Include values spanning low range and high-bit-set range (>= 1<<63)
				// to verify unsigned 64-bit comparison in assembly.
				for i := 0; i < count; i++ {
					if i < count/2 {
						keys[i] = uint64(i*2 + 10)
					} else {
						keys[i] = (uint64(1) << 63) + uint64(i*2+10)
					}
				}
				n := buildBE8Leaf(t, bufSize, shape.opts, keys)
				if int(n.Count()) != count {
					t.Fatalf("count=%d got %d", count, n.Count())
				}

				// Build query set: min, max, boundary, all present keys, and gaps.
				queries := make([]uint64, 0, count*2+6)
				queries = append(queries, 0, 1, 9, (uint64(1)<<63)-1, uint64(1)<<63, math.MaxUint64)
				for _, kv := range keys {
					if kv > 0 {
						queries = append(queries, kv-1)
					}
					queries = append(queries, kv)
					if kv < math.MaxUint64 {
						queries = append(queries, kv+1)
					}
				}

				var qbuf [8]byte
				for _, q := range queries {
					binary.BigEndian.PutUint64(qbuf[:], q)
					gotIdx, gotFound, gotErr := n.SearchLeaf(qbuf[:])
					var wantIdx uint16
					var wantFound bool
					var wantErr error
					if shape.columnar {
						wantIdx, wantFound, wantErr = scalarSearchLeafColumnarV2Reference(n, qbuf[:])
					} else {
						wantIdx, wantFound, wantErr = scalarSearchLeafPlainReference(n, qbuf[:])
					}
					if gotIdx != wantIdx || gotFound != wantFound || gotErr != wantErr {
						t.Fatalf("shape=%s count=%d query=%#x: got (%d,%v,%v), want (%d,%v,%v)",
							shape.name, count, q, gotIdx, gotFound, gotErr, wantIdx, wantFound, wantErr)
					}
				}
			}
		})
	}
}

func TestSearchLeafBE8Asm_MixedKeyLengthsFallback(t *testing.T) {
	// Mix 4B, 7B, 8B, 9B, and 16B keys in strictly sorted lexicographical order.
	rawKeys := make([][]byte, 0, 64)
	for i := 0; i < 64; i++ {
		var k []byte
		switch i % 5 {
		case 0:
			k = make([]byte, 4)
			binary.BigEndian.PutUint32(k, uint32(i*100))
		case 1:
			k = make([]byte, 7)
			binary.BigEndian.PutUint32(k[:4], uint32(i*100))
		case 2:
			k = make([]byte, 8)
			binary.BigEndian.PutUint32(k[:4], uint32(i*100))
			binary.BigEndian.PutUint32(k[4:], uint32(i))
		case 3:
			k = make([]byte, 9)
			binary.BigEndian.PutUint32(k[:4], uint32(i*100))
			k[8] = byte(i)
		case 4:
			k = make([]byte, 16)
			binary.BigEndian.PutUint32(k[:4], uint32(i*100))
			binary.BigEndian.PutUint64(k[8:], uint64(i))
		}
		rawKeys = append(rawKeys, k)
	}

	for _, columnar := range []bool{false, true} {
		buf := make([]byte, page.PageSize)
		b := NewBuilderWithOptions(buf, page.PageTypeLeaf, BuilderOptions{LeafColumnar: columnar})
		b.SetPageID(1)
		for i, k := range rawKeys {
			if err := b.AddLeafEntry(k, []byte{byte(i)}, FlagInline, page.ValuePtr{}); err != nil {
				t.Fatalf("columnar=%v AddLeafEntry(%d): %v", columnar, i, err)
			}
		}
		n := b.Finish()

		// Query with 8-byte keys (triggers asm fast path + fallback on non-8B probes)
		// and with exact keys of all lengths.
		var q8 [8]byte
		for i := 0; i < 64; i++ {
			binary.BigEndian.PutUint32(q8[:4], uint32(i*100))
			binary.BigEndian.PutUint32(q8[4:], uint32(i))

			for _, q := range [][]byte{q8[:], rawKeys[i]} {
				gotIdx, gotFound, gotErr := n.SearchLeaf(q)
				var wantIdx uint16
				var wantFound bool
				var wantErr error
				if columnar {
					wantIdx, wantFound, wantErr = scalarSearchLeafColumnarV2Reference(n, q)
				} else {
					wantIdx, wantFound, wantErr = scalarSearchLeafPlainReference(n, q)
				}
				if gotIdx != wantIdx || gotFound != wantFound || gotErr != wantErr {
					t.Fatalf("columnar=%v query=%x: got (%d,%v,%v), want (%d,%v,%v)",
						columnar, q, gotIdx, gotFound, gotErr, wantIdx, wantFound, wantErr)
				}
			}
		}
	}
}

func TestSearchLeafBE8Asm_CorruptedPages(t *testing.T) {
	keys := make([]uint64, 32)
	for i := range keys {
		keys[i] = uint64(i * 10)
	}
	var q [8]byte
	binary.BigEndian.PutUint64(q[:], 160) // mid key (idx 16)

	t.Run("columnarV2_keyStart_before_headerEnd", func(t *testing.T) {
		n := buildBE8Leaf(t, page.PageSize, BuilderOptions{LeafColumnar: true}, keys)
		// Corrupt keyDir[16] to point inside header (e.g. offset 16), keyDir[17] to 24 (len 8, but < headerEnd).
		binary.LittleEndian.PutUint16(n.data[NodeHeaderSize+16*2:], 16)
		binary.LittleEndian.PutUint16(n.data[NodeHeaderSize+17*2:], 24)
		_, _, err := n.SearchLeaf(q[:])
		if err != ErrCorruptedNode {
			t.Fatalf("expected ErrCorruptedNode, got %v", err)
		}
	})

	t.Run("columnarV2_keyEnd_past_dataLen", func(t *testing.T) {
		n := buildBE8Leaf(t, page.PageSize, BuilderOptions{LeafColumnar: true}, keys)
		binary.LittleEndian.PutUint16(n.data[NodeHeaderSize+17*2:], uint16(len(n.data)+8))
		_, _, err := n.SearchLeaf(q[:])
		if err != ErrCorruptedNode {
			t.Fatalf("expected ErrCorruptedNode, got %v", err)
		}
	})

	t.Run("columnarV2_keyEnd_before_keyStart", func(t *testing.T) {
		n := buildBE8Leaf(t, page.PageSize, BuilderOptions{LeafColumnar: true}, keys)
		kStart := binary.LittleEndian.Uint16(n.data[NodeHeaderSize+16*2:])
		binary.LittleEndian.PutUint16(n.data[NodeHeaderSize+17*2:], kStart-1)
		_, _, err := n.SearchLeaf(q[:])
		if err != ErrCorruptedNode {
			t.Fatalf("expected ErrCorruptedNode, got %v", err)
		}
	})

	t.Run("plain_ptr_before_header", func(t *testing.T) {
		n := buildBE8Leaf(t, page.PageSize, BuilderOptions{}, keys)
		binary.LittleEndian.PutUint16(n.data[NodeHeaderSize+16*2:], 8)
		_, _, err := n.SearchLeaf(q[:])
		if err != ErrCorruptedNode {
			t.Fatalf("expected ErrCorruptedNode, got %v", err)
		}
	})

	t.Run("plain_ptr_past_dataLen", func(t *testing.T) {
		n := buildBE8Leaf(t, page.PageSize, BuilderOptions{}, keys)
		binary.LittleEndian.PutUint16(n.data[NodeHeaderSize+16*2:], uint16(len(n.data)-4))
		_, _, err := n.SearchLeaf(q[:])
		if err != ErrCorruptedNode {
			t.Fatalf("expected ErrCorruptedNode, got %v", err)
		}
	})

	t.Run("plain_truncated_key", func(t *testing.T) {
		n := buildBE8Leaf(t, page.PageSize, BuilderOptions{}, keys)
		// Point dir[16] to len(data)-10 where header fits (7 bytes) but 8-byte key overflows.
		off := len(n.data) - 10
		binary.LittleEndian.PutUint16(n.data[off:off+2], 8)
		binary.LittleEndian.PutUint16(n.data[NodeHeaderSize+16*2:], uint16(off))
		_, _, err := n.SearchLeaf(q[:])
		if err != ErrCorruptedNode {
			t.Fatalf("expected ErrCorruptedNode, got %v", err)
		}
	})

	t.Run("direct_asm_invalid_args_abort", func(t *testing.T) {
		buf := make([]byte, 64)
		if idx, found := searchLeafColumnarV2BE8Asm(&buf[0], len(buf), 16, 32, 0, 0); idx != -1 || found != 0 {
			t.Fatalf("count=0: got (%d,%d), want (-1,0)", idx, found)
		}
		if idx, found := searchLeafColumnarV2BE8Asm(&buf[0], len(buf), -1, 32, 4, 0); idx != -1 || found != 0 {
			t.Fatalf("keyDirStart=-1: got (%d,%d), want (-1,0)", idx, found)
		}
		if idx, found := searchLeafColumnarV2BE8Asm(&buf[0], len(buf), 16, 100, 4, 0); idx != -1 || found != 0 {
			t.Fatalf("headerEnd>dataLen: got (%d,%d), want (-1,0)", idx, found)
		}
		if idx, found := searchLeafColumnarV2BE8Asm(&buf[0], len(buf), 16, 32, 70000, 0); idx != -1 || found != 0 {
			t.Fatalf("count>65535: got (%d,%d), want (-1,0)", idx, found)
		}
		if idx, found := searchLeafPlainBE8Asm(&buf[0], len(buf), 0, 0); idx != -1 || found != 0 {
			t.Fatalf("plain count=0: got (%d,%d), want (-1,0)", idx, found)
		}
		if idx, found := searchLeafPlainBE8Asm(&buf[0], len(buf), 100, 0); idx != -1 || found != 0 {
			t.Fatalf("plain dir overflow: got (%d,%d), want (-1,0)", idx, found)
		}
		if idx, found := searchLeafPlainBE8Asm(&buf[0], len(buf), 70000, 0); idx != -1 || found != 0 {
			t.Fatalf("plain count>65535: got (%d,%d), want (-1,0)", idx, found)
		}
	})
}

func benchmarkSearchLeafBE8Mode(b *testing.B, opts BuilderOptions, randomOrder bool) {
	buf := make([]byte, page.PageSize)
	builder := NewBuilderWithOptions(buf, page.PageTypeLeaf, opts)
	builder.SetPageID(1)

	inserted := 0
	for i := 0; i < benchKeyCount; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i*2))
		if err := builder.AddLeafEntry(k[:], nil, FlagPointer, page.ValuePtr{Offset: uint64(i + 1), Length: 64, FileID: 1}); err != nil {
			if err == ErrNodeFull {
				break
			}
			b.Fatalf("AddLeafEntry: %v", err)
		}
		inserted++
	}
	n := builder.Finish()
	if inserted <= smallSearchThreshold {
		b.Fatalf("expected > %d keys, got %d", smallSearchThreshold, inserted)
	}

	const queryCount = 1024
	queries := make([][8]byte, queryCount)
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < queryCount; i++ {
		var q uint64
		if randomOrder {
			// Mix of hits (even) and misses (odd) across the full key range.
			q = uint64(rng.Intn(inserted * 2))
		} else {
			q = uint64((i % inserted) * 2)
		}
		binary.BigEndian.PutUint64(queries[i][:], q)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := n.SearchLeaf(queries[i&(queryCount-1)][:]); err != nil {
			b.Fatalf("SearchLeaf: %v", err)
		}
	}
}

func BenchmarkSearchLeafBE8(b *testing.B) {
	b.Run("ColumnarV2/Random", func(b *testing.B) {
		benchmarkSearchLeafBE8Mode(b, BuilderOptions{LeafColumnar: true}, true)
	})
	b.Run("ColumnarV2/Sequential", func(b *testing.B) {
		benchmarkSearchLeafBE8Mode(b, BuilderOptions{LeafColumnar: true}, false)
	})
	b.Run("Plain/Random", func(b *testing.B) {
		benchmarkSearchLeafBE8Mode(b, BuilderOptions{}, true)
	})
	b.Run("Plain/Sequential", func(b *testing.B) {
		benchmarkSearchLeafBE8Mode(b, BuilderOptions{}, false)
	})
}
