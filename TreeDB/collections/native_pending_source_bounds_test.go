package collections

import (
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/cowbtree"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
)

type pendingBoundsNoopLease struct{}

func (pendingBoundsNoopLease) Close() {}

func pendingBoundsAdmit(uint64) (cowbtree.OwnedMapLease, error) {
	return pendingBoundsNoopLease{}, nil
}

func pendingBoundsNewBudget(tb testing.TB) *memtable.COWBudget {
	tb.Helper()
	limits := memtable.DefaultCOWLimits()
	limits.MaxInFlightBytes = 128 << 20
	limits.MaxGenerationBytes = 128 << 20
	limits.MaxRetiredBytes = 256 << 20
	b, err := memtable.NewCOWBudget(limits)
	if err != nil {
		tb.Fatalf("NewCOWBudget: %v", err)
	}
	tb.Cleanup(func() { b.Close() })
	return b
}

func pendingBoundsBuildRoot(tb testing.TB, b *memtable.COWBudget, entries []memtable.COWMutation) *memtable.COWRoot {
	tb.Helper()
	w, err := b.NewNativeCOWWriter(nativePendingSourceCharge())
	if err != nil {
		tb.Fatalf("NewNativeCOWWriter: %v", err)
	}
	defer func() {
		ret := w.Close()
		ret.Drain()
	}()
	p, err := w.Prepare(entries, memtable.COWPrepareOptions{})
	if err != nil {
		tb.Fatalf("Prepare: %v", err)
	}
	return p.Publish()
}

func pendingBoundsMakeLayer(tb testing.TB, b *memtable.COWBudget, entries []memtable.COWMutation, older *nativePendingSources) *nativePendingSources {
	tb.Helper()
	root := pendingBoundsBuildRoot(tb, b, entries)
	src, err := newNativePendingSource(root)
	// newNativePendingSource retained its own reference to root; release our local ref.
	ret := root.Release()
	ret.Drain()
	if err != nil {
		tb.Fatalf("newNativePendingSource: %v", err)
	}
	list, err := newNativePendingSources(src, older, pendingBoundsAdmit)
	if err != nil {
		src.release().Complete()
		tb.Fatalf("newNativePendingSources: %v", err)
	}
	return list
}

func TestNativePendingSourcesGetTombstonesAndEdgeCases(t *testing.T) {
	b := pendingBoundsNewBudget(t)

	// Older layer: live keys k-000 .. k-009.
	olderEntries := make([]memtable.COWMutation, 10)
	for i := range olderEntries {
		olderEntries[i] = memtable.COWMutation{
			Key:   []byte(fmt.Sprintf("k-%03d", i)),
			Value: []byte(fmt.Sprintf("old-%03d", i)),
		}
	}
	layers := pendingBoundsMakeLayer(t, b, olderEntries, nil)

	// Empty middle layer: must be skipped cleanly.
	layers = pendingBoundsMakeLayer(t, b, nil, layers)

	// Single-key layer with a tombstone at k-005 (both minKey and maxKey).
	layers = pendingBoundsMakeLayer(t, b, []memtable.COWMutation{{
		Key:   []byte("k-005"),
		Flags: node.FlagTombstone,
	}}, layers)

	// Newer layer with tombstones at exact minKey (k-000), interior (k-003), and exact maxKey (k-009),
	// plus a live update at k-007.
	layers = pendingBoundsMakeLayer(t, b, []memtable.COWMutation{
		{Key: []byte("k-000"), Flags: node.FlagTombstone},
		{Key: []byte("k-003"), Flags: node.FlagTombstone},
		{Key: []byte("k-007"), Value: []byte("new-007")},
		{Key: []byte("k-009"), Flags: node.FlagTombstone},
	}, layers)
	defer func() {
		layers.release().Complete()
	}()

	// Tombstone at exact minKey of newest layer must shadow older live value.
	if rec, ok := layers.get([]byte("k-000")); !ok || rec.Flags != node.FlagTombstone {
		t.Fatalf("get(k-000)=(%+v, %v), want tombstone", rec, ok)
	}
	// Tombstone at interior of newest layer.
	if rec, ok := layers.get([]byte("k-003")); !ok || rec.Flags != node.FlagTombstone {
		t.Fatalf("get(k-003)=(%+v, %v), want tombstone", rec, ok)
	}
	// Tombstone in single-key middle layer.
	if rec, ok := layers.get([]byte("k-005")); !ok || rec.Flags != node.FlagTombstone {
		t.Fatalf("get(k-005)=(%+v, %v), want tombstone", rec, ok)
	}
	// Live update in newest layer.
	if rec, ok := layers.get([]byte("k-007")); !ok || rec.Value != "new-007" || rec.Flags != 0 {
		t.Fatalf("get(k-007)=(%+v, %v), want live new-007", rec, ok)
	}
	// Tombstone at exact maxKey of newest layer.
	if rec, ok := layers.get([]byte("k-009")); !ok || rec.Flags != node.FlagTombstone {
		t.Fatalf("get(k-009)=(%+v, %v), want tombstone", rec, ok)
	}
	// Unshadowed keys fall through to oldest layer.
	for _, key := range []string{"k-001", "k-002", "k-004", "k-006", "k-008"} {
		want := "old-" + key[2:]
		if rec, ok := layers.get([]byte(key)); !ok || rec.Value != want || rec.Flags != 0 {
			t.Fatalf("get(%s)=(%+v, %v), want live %s", key, rec, ok, want)
		}
	}
	// Keys outside all ranges miss.
	if _, ok := layers.get([]byte("a-before")); ok {
		t.Fatalf("get(a-before) unexpectedly hit")
	}
	if _, ok := layers.get([]byte("z-after")); ok {
		t.Fatalf("get(z-after) unexpectedly hit")
	}
}

func TestNativePendingSourcesGetSyntheticStructLiteralFallback(t *testing.T) {
	b := pendingBoundsNewBudget(t)
	root := pendingBoundsBuildRoot(t, b, []memtable.COWMutation{
		{Key: []byte("synth-key"), Value: []byte("synth-val")},
	})
	defer func() {
		ret := root.Release()
		ret.Drain()
	}()

	// Directly constructed without newNativePendingSource (mirrors synthetic test fixtures).
	list := &nativePendingSources{
		source: &nativePendingSource{root: root},
	}
	if rec, ok := list.get([]byte("synth-key")); !ok || rec.Value != "synth-val" {
		t.Fatalf("synthetic get=(%+v, %v), want synth-val", rec, ok)
	}
	if _, ok := list.get([]byte("missing")); ok {
		t.Fatalf("synthetic get(missing) unexpectedly hit")
	}
}

func TestNativePendingSourcesGetMultiLayerDisjointAndOverlapping(t *testing.T) {
	b := pendingBoundsNewBudget(t)

	for _, numLayers := range []int{4, 16} {
		t.Run(fmt.Sprintf("disjoint_%d", numLayers), func(t *testing.T) {
			var layers *nativePendingSources
			const keysPerLayer = 64
			for l := 0; l < numLayers; l++ {
				entries := make([]memtable.COWMutation, keysPerLayer)
				for i := 0; i < keysPerLayer; i++ {
					entries[i] = memtable.COWMutation{
						Key:   []byte(fmt.Sprintf("l%02d-k%04d", l, i)),
						Value: []byte(fmt.Sprintf("v-%02d-%04d", l, i)),
					}
				}
				layers = pendingBoundsMakeLayer(t, b, entries, layers)
			}
			defer func() { layers.release().Complete() }()

			for l := 0; l < numLayers; l++ {
				for _, idx := range []int{0, keysPerLayer / 2, keysPerLayer - 1} {
					key := []byte(fmt.Sprintf("l%02d-k%04d", l, idx))
					want := fmt.Sprintf("v-%02d-%04d", l, idx)
					rec, ok := layers.get(key)
					if !ok || rec.Value != want {
						t.Fatalf("get(%s)=(%+v, %v), want %s", key, rec, ok, want)
					}
				}
			}
			if _, ok := layers.get([]byte("l99-k0000")); ok {
				t.Fatalf("expected miss for out-of-range key")
			}

			probeHit := []byte("l00-k0000")
			probeMiss := []byte("l99-k0000")
			if allocs := testing.AllocsPerRun(100, func() {
				_, _ = layers.get(probeHit)
				_, _ = layers.get(probeMiss)
			}); allocs != 0 {
				t.Fatalf("expected 0 allocs/op in nativePendingSources.get, got %v", allocs)
			}
		})

		t.Run(fmt.Sprintf("overlapping_%d", numLayers), func(t *testing.T) {
			var layers *nativePendingSources
			const keysPerLayer = 64
			for l := 0; l < numLayers; l++ {
				entries := make([]memtable.COWMutation, keysPerLayer)
				base := l * 16 // 75% overlap with previous layer
				for i := 0; i < keysPerLayer; i++ {
					entries[i] = memtable.COWMutation{
						Key:   []byte(fmt.Sprintf("ov-%05d", base+i)),
						Value: []byte(fmt.Sprintf("layer-%02d", l)),
					}
				}
				layers = pendingBoundsMakeLayer(t, b, entries, layers)
			}
			defer func() { layers.release().Complete() }()

			maxKeyIdx := (numLayers-1)*16 + keysPerLayer - 1
			for k := 0; k <= maxKeyIdx; k++ {
				wantLayer := k / 16
				if wantLayer >= numLayers {
					wantLayer = numLayers - 1
				}
				key := []byte(fmt.Sprintf("ov-%05d", k))
				wantVal := fmt.Sprintf("layer-%02d", wantLayer)
				rec, ok := layers.get(key)
				if !ok || rec.Value != wantVal {
					t.Fatalf("get(%s)=(%+v, %v), want %s", key, rec, ok, wantVal)
				}
			}
		})
	}
}

func BenchmarkNativePendingSourcesGetMultiLayer(b *testing.B) {
	for _, numLayers := range []int{4, 16} {
		b.Run(fmt.Sprintf("Disjoint/Layers%d", numLayers), func(b *testing.B) {
			budget := pendingBoundsNewBudget(b)
			var layers *nativePendingSources
			const keysPerLayer = 256
			for l := 0; l < numLayers; l++ {
				entries := make([]memtable.COWMutation, keysPerLayer)
				for i := 0; i < keysPerLayer; i++ {
					entries[i] = memtable.COWMutation{
						Key:   []byte(fmt.Sprintf("l%02d-k%04d", l, i)),
						Value: []byte("value-payload"),
					}
				}
				layers = pendingBoundsMakeLayer(b, budget, entries, layers)
			}
			b.Cleanup(func() { layers.release().Complete() })

			// Probe oldest layer (worst case: walks all newer layers before hitting).
			oldestKeys := make([][]byte, 64)
			for i := range oldestKeys {
				oldestKeys[i] = []byte(fmt.Sprintf("l00-k%04d", i*4))
			}
			missKeys := make([][]byte, 64)
			for i := range missKeys {
				missKeys[i] = []byte(fmt.Sprintf("z-miss-%04d", i))
			}

			b.Run("HitOldest", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, ok := layers.get(oldestKeys[i&63]); !ok {
						b.Fatal("expected hit")
					}
				}
			})

			b.Run("MissOutOfRange", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, ok := layers.get(missKeys[i&63]); ok {
						b.Fatal("expected miss")
					}
				}
			})
		})
	}
}
