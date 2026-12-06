package collections

import (
	"context"
	"fmt"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func BenchmarkChangeStream_InactiveCheckOnly(b *testing.B) {
	database, err := backenddb.Open(backenddb.Options{
		Dir:        b.TempDir(),
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(database)
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	b.ReportAllocs()
	b.ResetTimer()
	var active bool
	for i := 0; i < b.N; i++ {
		active = mgr.changeStreamEnabled()
	}
	if active {
		b.Fatal("expected inactive")
	}
}

func BenchmarkChangeStream_ActiveDispatch(b *testing.B) {
	database, err := backenddb.Open(backenddb.Options{
		Dir:        b.TempDir(),
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(database)
	defer func() {
		_ = mgr.Close()
		_ = database.Close()
	}()

	cs, err := mgr.Watch(context.Background(), WatchOptions{
		Collection: "bench.active",
		BufferSize: 1024,
	})
	if err != nil {
		b.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	id := []byte("doc-1")
	doc := []byte(`{"_id":"doc-1","v":1}`)
	b.ReportAllocs()
	b.ResetTimer()
	var consumed int
	for i := 0; i < b.N; i++ {
		mgr.emitChangeEvent(ChangeOpInsert, "bench.active", id, doc, DocumentFormatJSON)
		ev, ok, err := cs.TryNext()
		if err != nil {
			b.Fatalf("TryNext iter %d: %v", i, err)
		}
		if !ok || ev.OperationType != ChangeOpInsert {
			b.Fatalf("TryNext iter %d: got ok=%v op=%s, want ok=true op=%s", i, ok, ev.OperationType, ChangeOpInsert)
		}
		consumed++
	}
	b.StopTimer()
	if consumed != b.N {
		b.Fatalf("consumed=%d, want %d", consumed, b.N)
	}
}

func BenchmarkChangeStream_FullWindowWrap(b *testing.B) {
	for _, maxEvents := range []int{4096, 65536} {
		b.Run(fmt.Sprintf("MaxEvents=%d", maxEvents), func(b *testing.B) {
			database, err := backenddb.Open(backenddb.Options{
				Dir:        b.TempDir(),
				Durability: backenddb.DurabilityWALOffRelaxed,
			})
			if err != nil {
				b.Fatalf("open db: %v", err)
			}
			mgr := NewCollectionManager(database)
			defer func() {
				_ = mgr.Close()
				_ = database.Close()
			}()

			// Attach a watcher on a non-matching collection so capture is active
			// without queueing/blocking on watcher drain while isolating the
			// in-memory ring-buffer wrap cost under hub.mu.
			cs, err := mgr.Watch(context.Background(), WatchOptions{
				Collection: "bench.other",
			})
			if err != nil {
				b.Fatalf("Watch: %v", err)
			}
			defer func() { _ = cs.Close() }()

			hub := mgr.getChangeStreamHub()
			hub.mu.Lock()
			hub.maxHistory = maxEvents
			hub.mu.Unlock()

			id := []byte("doc-1")
			doc := []byte(`{"_id":"doc-1","v":1}`)
			// Pre-fill the ring buffer to full capacity so every benchmark
			// iteration performs a full-window wrap eviction.
			for i := 0; i < maxEvents; i++ {
				mgr.emitChangeEvent(ChangeOpInsert, "bench.wrap", id, doc, DocumentFormatJSON)
			}

			hub.mu.Lock()
			if hub.historyLen() != maxEvents {
				hub.mu.Unlock()
				b.Fatalf("expected full ring %d, got %d", maxEvents, hub.historyLen())
			}
			hub.mu.Unlock()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				mgr.emitChangeEvent(ChangeOpInsert, "bench.wrap", id, doc, DocumentFormatJSON)
			}
			b.StopTimer()
			if _, ok, err := cs.TryNext(); err != nil || ok {
				b.Fatalf("non-matching watcher TryNext: ok=%v err=%v, want ok=false err=nil", ok, err)
			}
			hub.mu.Lock()
			gotLen := hub.historyLen()
			hub.mu.Unlock()
			if gotLen != maxEvents {
				b.Fatalf("expected full ring %d after wrap, got %d", maxEvents, gotLen)
			}
		})
	}
}
