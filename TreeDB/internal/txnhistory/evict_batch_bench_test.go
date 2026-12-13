package txnhistory

import (
	"encoding/binary"
	"testing"

	"github.com/snissn/gomap/TreeDB/batch"
)

func BenchmarkHistoryBatchEvictSteady(b *testing.B) {
	const ringSize = MaxJournalCapacity // 65536 (1 GiB StandaloneCOWMemtableLimits)

	b.Run("RawInline/DistinctKeys", func(b *testing.B) {
		const keyMask = (1 << 18) - 1 // 262144 distinct keys > 65536 ring
		keys := make([][]byte, keyMask+1)
		for i := range keys {
			k := make([]byte, 16)
			copy(k, "txnhist-")
			binary.BigEndian.PutUint64(k[8:], uint64(i))
			keys[i] = k
		}
		j, err := New(ringSize, 128<<20, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer j.Close()

		entries := make([]batch.Entry, 1)
		seq := uint64(0)
		for i := 0; i < ringSize; i++ {
			seq++
			entries[0] = batch.Entry{Type: batch.OpPut, Key: keys[i&keyMask]}
			p, err := j.Prepare(entries, nil, false)
			if err != nil || !j.Install(p, seq) {
				b.Fatalf("prefill %d failed: %v", i, err)
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			seq++
			entries[0] = batch.Entry{Type: batch.OpPut, Key: keys[(ringSize+i)&keyMask]}
			p, err := j.Prepare(entries, nil, false)
			if err != nil || !j.Install(p, seq) {
				b.Fatalf("steady %d failed: %v", i, err)
			}
		}
	})

	b.Run("RawInline/RepeatedOverwrites", func(b *testing.B) {
		const keyMask = 256 - 1
		keys := make([][]byte, keyMask+1)
		for i := range keys {
			k := make([]byte, 16)
			copy(k, "txnhist-")
			binary.BigEndian.PutUint64(k[8:], uint64(i))
			keys[i] = k
		}
		j, err := New(ringSize, 128<<20, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer j.Close()

		entries := make([]batch.Entry, 1)
		seq := uint64(0)
		for i := 0; i < ringSize; i++ {
			seq++
			entries[0] = batch.Entry{Type: batch.OpPut, Key: keys[i&keyMask]}
			p, err := j.Prepare(entries, nil, false)
			if err != nil || !j.Install(p, seq) {
				b.Fatalf("prefill %d failed: %v", i, err)
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			seq++
			entries[0] = batch.Entry{Type: batch.OpPut, Key: keys[(ringSize+i)&keyMask]}
			p, err := j.Prepare(entries, nil, false)
			if err != nil || !j.Install(p, seq) {
				b.Fatalf("steady %d failed: %v", i, err)
			}
		}
	})

	b.Run("NativeUpdateOne/DistinctKeys", func(b *testing.B) {
		const keyMask = (1 << 18) - 1
		nsPrimary := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 0, Interpretation: 1}
		nsIndex := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
		keys := make([][]byte, keyMask+1)
		for i := range keys {
			k := make([]byte, 16)
			copy(k, "doc-id--")
			binary.BigEndian.PutUint64(k[8:], uint64(i))
			keys[i] = k
		}
		j, err := New(ringSize, 128<<20, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer j.Close()

		effects := make([]Effect, 2)
		seq := uint64(0)
		for i := 0; i < ringSize/2; i++ {
			seq++
			k := keys[i&keyMask]
			effects[0] = Effect{Namespace: nsPrimary, Kind: PointEffect, Key: k}
			effects[1] = Effect{Namespace: nsIndex, Kind: PointEffect, Key: k}
			p, err := j.PrepareEffects(nil, nil, false, effects)
			if err != nil || !j.Install(p, seq) {
				b.Fatalf("prefill %d failed: %v", i, err)
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			seq++
			k := keys[(ringSize/2+i)&keyMask]
			effects[0] = Effect{Namespace: nsPrimary, Kind: PointEffect, Key: k}
			effects[1] = Effect{Namespace: nsIndex, Kind: PointEffect, Key: k}
			p, err := j.PrepareEffects(nil, nil, false, effects)
			if err != nil || !j.Install(p, seq) {
				b.Fatalf("steady %d failed: %v", i, err)
			}
		}
	})

	b.Run("PointChangedIn/Ring65536", func(b *testing.B) {
		const keyMask = (1 << 18) - 1
		nsPrimary := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 0, Interpretation: 1}
		keys := make([][]byte, keyMask+1)
		for i := range keys {
			k := make([]byte, 16)
			copy(k, "doc-id--")
			binary.BigEndian.PutUint64(k[8:], uint64(i))
			keys[i] = k
		}
		j, err := New(ringSize, 128<<20, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer j.Close()

		effects := make([]Effect, 1)
		seq := uint64(0)
		for i := 0; i < ringSize; i++ {
			seq++
			effects[0] = Effect{Namespace: nsPrimary, Kind: PointEffect, Key: keys[i]}
			p, err := j.PrepareEffects(nil, nil, false, effects)
			if err != nil || !j.Install(p, seq) {
				b.Fatalf("prefill %d failed: %v", i, err)
			}
		}

		start := seq - 100
		b.ReportAllocs()
		b.ResetTimer()
		var hits int
		for i := 0; i < b.N; i++ {
			if j.PointChangedIn(start, nsPrimary, keys[i&keyMask]) {
				hits++
			}
		}
		if hits < 0 {
			b.Fatal("unreachable")
		}
	})
}
