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

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, err := cs.Next(context.Background()); err != nil {
				return
			}
		}
	}()

	id := []byte("doc-1")
	doc := []byte(`{"_id":"doc-1","v":1}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mgr.emitChangeEvent(ChangeOpInsert, "bench.active", id, doc, DocumentFormatJSON)
	}
	b.StopTimer()
	_ = cs.Close()
	<-done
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
		})
	}
}
