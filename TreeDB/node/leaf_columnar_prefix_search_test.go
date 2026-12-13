package node

import (
	"bytes"
	"math/rand"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func searchLeafReferenceLinear(n *Node, key []byte) (uint16, bool, error) {
	count := n.Count()
	for idx := uint16(0); idx < count; idx++ {
		k, _, _, _, err := n.GetLeafEntryView(idx)
		if err != nil {
			return 0, false, err
		}
		cmp := bytes.Compare(k, key)
		if cmp >= 0 {
			return idx, cmp == 0, nil
		}
	}
	return count, false, nil
}

func TestLeafColumnarPrefixSearchMatchesReference(t *testing.T) {
	const keys = 128
	data := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(data, page.PageTypeLeaf, BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
	})
	b.SetPageID(1)

	sourceKeys := makeBenchKeys(keys, 24)
	for i := 0; i < keys; i++ {
		flags := byte(FlagInline)
		var val []byte
		var ptr page.ValuePtr
		switch i % 3 {
		case 0:
			flags = FlagInline
			val = []byte{byte(i), byte(i >> 8)}
		case 1:
			flags = FlagPointer
			ptr = page.ValuePtr{Offset: uint64(4096 + i), Length: 91, FileID: 2}
		default:
			flags = FlagTombstone
		}
		if err := b.AddLeafEntry(sourceKeys[i], val, flags, ptr); err != nil {
			t.Fatalf("AddLeafEntry: %v", err)
		}
	}

	n := b.Finish()
	if !n.leafColumnar() || !n.leafPrefixCompressed() || !n.leafPrefixV2() {
		t.Fatalf("expected combined columnar+prefix v2 flags")
	}

	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 10_000; i++ {
		var q []byte
		switch i % 4 {
		case 0:
			q = sourceKeys[rng.Intn(len(sourceKeys))]
		case 1:
			candidate := append([]byte(nil), sourceKeys[rng.Intn(len(sourceKeys))]...)
			if len(candidate) > 0 {
				candidate[len(candidate)-1] ^= 0x01
			}
			q = candidate
		case 2:
			q = []byte{0x00}
		default:
			q = []byte{0xFF, 0xFF, byte(i)}
		}

		gotIdx, gotFound, err := n.SearchLeaf(q)
		if err != nil {
			t.Fatalf("SearchLeaf: %v", err)
		}
		wantIdx, wantFound, err := searchLeafReferenceLinear(n, q)
		if err != nil {
			t.Fatalf("reference search: %v", err)
		}
		if gotIdx != wantIdx || gotFound != wantFound {
			t.Fatalf("mismatch q=%x got=(%d,%v) want=(%d,%v)", q, gotIdx, gotFound, wantIdx, wantFound)
		}
	}
}

func TestLeafColumnarPrefixSearchDoesNotUseLeafEntryKeyAt(t *testing.T) {
	const keys = smallSearchThreshold + 4
	data := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(data, page.PageTypeLeaf, BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
	})
	b.SetPageID(1)

	for i := 0; i < keys; i++ {
		k := make([]byte, 8)
		for j := 0; j < 6; j++ {
			k[j] = 'a'
		}
		k[6] = byte(i >> 8)
		k[7] = byte(i)
		if err := b.AddLeafEntry(k, []byte("v"), FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("add leaf entry: %v", err)
		}
	}

	n := b.Finish()
	n.leafValid = true

	if _, _, err := n.SearchLeaf([]byte{'a', 'a', 'a', 'a', 'a', 'a', 0, byte(keys / 2)}); err != nil {
		t.Fatalf("search leaf: %v", err)
	}
	if !n.leafValid {
		t.Fatalf("SearchLeaf cleared leafValid; expected combined columnar+prefix search to avoid leafEntryKeyAt")
	}
}

func TestLeafColumnarPrefixV2_AllInlineAllowsEmptyValues(t *testing.T) {
	data := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(data, page.PageTypeLeaf, BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
	})
	b.SetPageID(1)

	keys := [][]byte{
		[]byte("a"),
		[]byte("b"),
		[]byte("c"),
		[]byte("d"),
	}
	values := [][]byte{
		[]byte("value-a"),
		nil, // empty inline value (len=0)
		[]byte("value-c"),
		[]byte(""),
	}

	for i := range keys {
		if err := b.AddLeafEntry(keys[i], values[i], FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry(%q): %v", keys[i], err)
		}
	}

	n := b.Finish()
	if !n.leafColumnar() || !n.leafPrefixCompressed() || !n.leafPrefixV2() {
		t.Fatalf("expected combined columnar+prefix v2 flags")
	}

	for i := range keys {
		k, v, _, flags, err := n.GetLeafEntryView(uint16(i))
		if err != nil {
			t.Fatalf("GetLeafEntryView(%d): %v", i, err)
		}
		if !bytes.Equal(k, keys[i]) {
			t.Fatalf("key mismatch idx=%d got=%q want=%q", i, k, keys[i])
		}
		if flags != FlagInline {
			t.Fatalf("flags mismatch idx=%d got=%d want=%d", i, flags, FlagInline)
		}
		if len(v) != len(values[i]) {
			t.Fatalf("value len mismatch idx=%d got=%d want=%d", i, len(v), len(values[i]))
		}
		if !bytes.Equal(v, values[i]) {
			t.Fatalf("value mismatch idx=%d got=%q want=%q", i, v, values[i])
		}
	}
}

func benchmarkSearchLeafPrefixVariant(b *testing.B, opts BuilderOptions) {
	const keyCount = 128
	keys := makeBenchKeys(keyCount, 24)

	data := make([]byte, page.PageSize)
	builder := NewBuilderWithOptions(data, page.PageTypeLeaf, opts)
	builder.SetPageID(1)
	for i := 0; i < keyCount; i++ {
		flags := byte(FlagInline)
		var val []byte
		var ptr page.ValuePtr
		switch i % 3 {
		case 0:
			flags = FlagInline
			val = []byte{byte(i), byte(i + 1)}
		case 1:
			flags = FlagPointer
			ptr = page.ValuePtr{Offset: uint64(1000 + i), Length: 71, FileID: 2}
		default:
			flags = FlagTombstone
		}
		if err := builder.AddLeafEntry(keys[i], val, flags, ptr); err != nil {
			b.Fatalf("AddLeafEntry: %v", err)
		}
	}
	n := builder.Finish()

	queries := make([][]byte, 4096)
	for i := range queries {
		k := append([]byte(nil), keys[i%len(keys)]...)
		if i&1 == 1 && len(k) > 0 {
			k[len(k)-1] ^= 0x01
		}
		queries[i] = k
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q := queries[i&(len(queries)-1)]
		if _, _, err := n.SearchLeaf(q); err != nil {
			b.Fatalf("SearchLeaf: %v", err)
		}
	}
}

func BenchmarkSearchLeaf_PrefixV2(b *testing.B) {
	benchmarkSearchLeafPrefixVariant(b, BuilderOptions{
		LeafPrefixCompression: true,
	})
}

func BenchmarkSearchLeaf_ColumnarPrefixV2(b *testing.B) {
	benchmarkSearchLeafPrefixVariant(b, BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
	})
}

func makeWideVarLenBenchKeys(count int) [][]byte {
	keys := make([][]byte, count)
	sharedA := bytes.Repeat([]byte("tenant/acme-corp/service/orders/shard-0042/"), 4)   // 172 B
	sharedB := bytes.Repeat([]byte("tenant/beta-labs/service/ledger/partition-09/"), 6) // 270 B
	for i := 0; i < count; i++ {
		var base []byte
		switch i % 4 {
		case 0:
			base = append([]byte(nil), sharedA...)
			base = append(base, byte('0'+(i/100)%10), byte('0'+(i/10)%10), byte('0'+i%10))
		case 1:
			// Strict extension of case 0's key family with longer suffix (>256 B).
			base = append([]byte(nil), sharedA...)
			base = append(base, byte('0'+(i/100)%10), byte('0'+(i/10)%10), byte('0'+i%10))
			base = append(base, bytes.Repeat([]byte("/sub"), 25)...)
		case 2:
			base = append([]byte(nil), sharedB...)
			base = append(base, byte('0'+(i/100)%10), byte('0'+(i/10)%10), byte('0'+i%10))
		default:
			// Wide >512 B key to prove zero-alloc beyond any fixed stack buffer.
			base = append([]byte(nil), sharedB...)
			base = append(base, bytes.Repeat([]byte("wide-segment/"), 22)...)
			base = append(base, byte('0'+(i/100)%10), byte('0'+(i/10)%10), byte('0'+i%10))
		}
		keys[i] = base
	}
	// Ensure strictly sorted unique order.
	for i := 0; i < len(keys); i++ {
		for j := i + 1; j < len(keys); j++ {
			if bytes.Compare(keys[j], keys[i]) < 0 {
				keys[i], keys[j] = keys[j], keys[i]
			}
		}
	}
	return keys
}

func TestLeafPrefixSearchWideKeysZeroAlloc(t *testing.T) {
	keys := makeWideVarLenBenchKeys(40)
	// Also test an exact strict prefix pair and wide >512B keys in the same restart block.
	for _, tc := range []struct {
		name string
		opts BuilderOptions
	}{
		{name: "prefix_v2", opts: BuilderOptions{LeafPrefixCompression: true}},
		{name: "columnar_prefix_v2", opts: BuilderOptions{LeafPrefixCompression: true, LeafColumnar: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Use a 16 KiB page buffer so all 40 wide keys (including >512 B) fit
			// across multiple restart intervals (> smallSearchThreshold).
			data := make([]byte, 16*1024)
			b := NewBuilderWithOptions(data, page.PageTypeLeaf, tc.opts)
			b.SetPageID(1)
			inserted := 0
			for i, k := range keys {
				if err := b.AddLeafEntry(k, []byte{byte(i)}, FlagInline, page.ValuePtr{}); err != nil {
					if err == ErrNodeFull {
						break
					}
					t.Fatalf("AddLeafEntry(%d): %v", i, err)
				}
				inserted++
			}
			if inserted <= leafPrefixRestartInterval+4 {
				t.Fatalf("expected >%d inserted wide keys, got %d", leafPrefixRestartInterval+4, inserted)
			}
			n := b.Finish()

			// Build exhaustive query set: exact matches, strict prefixes, strict
			// extensions, lexicographical neighbors, before-first, and after-last.
			queries := make([][]byte, 0, inserted*3+4)
			queries = append(queries, []byte{}, []byte{0x00}, bytes.Repeat([]byte{0xFF}, 600))
			for i := 0; i < inserted; i++ {
				k := keys[i]
				queries = append(queries, k)
				if len(k) > 1 {
					queries = append(queries, k[:len(k)-1])
				}
				ext := append(append([]byte(nil), k...), 0x00)
				queries = append(queries, ext)
				mut := append([]byte(nil), k...)
				mut[len(mut)-1] ^= 0x01
				queries = append(queries, mut)
			}

			for _, q := range queries {
				wantIdx, wantFound, err := searchLeafReferenceLinear(n, q)
				if err != nil {
					t.Fatalf("reference search: %v", err)
				}
				gotIdx, gotFound, err := n.SearchLeaf(q)
				if err != nil {
					t.Fatalf("SearchLeaf(len=%d): %v", len(q), err)
				}
				if gotIdx != wantIdx || gotFound != wantFound {
					t.Fatalf("mismatch len(q)=%d got=(%d,%v) want=(%d,%v)", len(q), gotIdx, gotFound, wantIdx, wantFound)
				}
			}

			// SearchLeaf must never touch n.keyScratch or invalidate cached key views.
			n.leafValid = true
			for _, q := range queries {
				if _, _, err := n.SearchLeaf(q); err != nil {
					t.Fatalf("SearchLeaf: %v", err)
				}
				if !n.leafValid {
					t.Fatalf("SearchLeaf invalidated leafValid on key len=%d", len(q))
				}
			}

			// Verify 0 allocs/op on a fresh Node (nil keyScratch) for wide keys (>128 B and >512 B).
			fresh := NewNodeView(data)
			qIdx := 0
			allocs := testing.AllocsPerRun(200, func() {
				q := queries[qIdx%len(queries)]
				qIdx++
				if _, _, err := fresh.SearchLeaf(q); err != nil {
					panic(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("SearchLeaf allocated %v times/op on wide keys, want 0", allocs)
			}
		})
	}
}

func BenchmarkSearchLeaf_ColumnarPrefixV2_WideKeys(b *testing.B) {
	keys := makeWideVarLenBenchKeys(40)
	data := make([]byte, 16*1024)
	builder := NewBuilderWithOptions(data, page.PageTypeLeaf, BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
	})
	builder.SetPageID(1)
	inserted := 0
	for i, k := range keys {
		if err := builder.AddLeafEntry(k, []byte{byte(i)}, FlagInline, page.ValuePtr{}); err != nil {
			if err == ErrNodeFull {
				break
			}
			b.Fatalf("AddLeafEntry(%d): %v", i, err)
		}
		inserted++
	}
	n := builder.Finish()
	queries := make([][]byte, 1024)
	for i := range queries {
		k := append([]byte(nil), keys[i%inserted]...)
		if i&1 == 1 {
			k[len(k)-1] ^= 0x01
		}
		queries[i] = k
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := n.SearchLeaf(queries[i&(len(queries)-1)]); err != nil {
			b.Fatalf("SearchLeaf: %v", err)
		}
	}
}
