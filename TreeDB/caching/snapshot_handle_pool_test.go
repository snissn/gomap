package caching

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
	"unsafe"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestSnapshotHandleSize(t *testing.T) {
	got := unsafe.Sizeof(Snapshot{})
	t.Logf("unsafe.Sizeof(caching.Snapshot{}) = %d B (body = %d B)", got, unsafe.Sizeof(cachingSnapshotBody{}))
	if got > 96 {
		t.Fatalf("unsafe.Sizeof(caching.Snapshot{}) = %d B, want <= 96 B", got)
	}
}

func assertSnapshotFailsClosed(t *testing.T, snap *Snapshot, key []byte) {
	t.Helper()

	if _, err := snap.Get(key); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("Get err=%v, want ErrClosed", err)
	}
	if _, err := snap.GetAppend(key, nil); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("GetAppend err=%v, want ErrClosed", err)
	}
	if _, err := snap.GetUnsafe(key); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("GetUnsafe err=%v, want ErrClosed", err)
	}
	if _, _, err := snap.GetVersioned(key); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("GetVersioned err=%v, want ErrClosed", err)
	}
	if _, _, err := snap.GetVersionedAppend(key, nil); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("GetVersionedAppend err=%v, want ErrClosed", err)
	}
	if _, err := snap.Has(key); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("Has err=%v, want ErrClosed", err)
	}
	if _, err := snap.HasMany([][]byte{key}); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("HasMany err=%v, want ErrClosed", err)
	}
	if _, err := snap.HasPrefixes([][]byte{key}); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("HasPrefixes err=%v, want ErrClosed", err)
	}
	if _, err := snap.GetEntry(key); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("GetEntry err=%v, want ErrClosed", err)
	}
	if _, err := snap.GetEntryExact(key); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("GetEntryExact err=%v, want ErrClosed", err)
	}
	if err := snap.GetManyView([][]byte{key}, func(int, []byte, []byte, bool) error { return nil }); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("GetManyView err=%v, want ErrClosed", err)
	}
	if it, err := snap.Iterator(nil, nil); !errors.Is(err, backenddb.ErrClosed) || it != nil {
		t.Fatalf("Iterator=(%v, %v), want (nil, ErrClosed)", it, err)
	}
	if it, err := snap.ReverseIterator(nil, nil); !errors.Is(err, backenddb.ErrClosed) || it != nil {
		t.Fatalf("ReverseIterator=(%v, %v), want (nil, ErrClosed)", it, err)
	}
	if err := snap.Iterate(nil, nil, func(_, _ []byte) error { return nil }); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("Iterate err=%v, want ErrClosed", err)
	}
	if err := snap.ReverseIterate(nil, nil, func(_, _ []byte) error { return nil }); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("ReverseIterate err=%v, want ErrClosed", err)
	}
	if p := snap.Pager(); p != nil {
		t.Fatalf("Pager()=%v, want nil", p)
	}
	if st := snap.State(); st != nil {
		t.Fatalf("State()=%v, want nil", st)
	}
	if tok, ok := snap.StateToken(); ok || tok != (backenddb.StateToken{}) {
		t.Fatalf("StateToken()=(%+v, %v), want zero, false", tok, ok)
	}
	if st := snap.NativeSemanticState(); st != nil {
		t.Fatalf("NativeSemanticState()=%v, want nil", st)
	}
	if _, _, _, err := snap.SeekGEVersionRange(key, nil); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("SeekGEVersionRange err=%v, want ErrClosed", err)
	}
	if err := snap.SeekGEVersionRanges(nil, nil, nil); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("SeekGEVersionRanges err=%v, want ErrClosed", err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("Close() err=%v, want nil", err)
	}
}

func TestSnapshotDetachedBodyAndZeroValueSafeUnderRace(t *testing.T) {
	key := []byte("k1")
	val := []byte("v1")

	// Zero-value handle must fail closed both before and after Close.
	zero := &Snapshot{}
	assertSnapshotFailsClosed(t, zero, key)
	assertSnapshotFailsClosed(t, zero, key)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer backend.Close()

	cached, err := Open(dir, backend, Options{FlushThreshold: 1024 * 1024})
	if err != nil {
		t.Fatalf("open cached: %v", err)
	}
	defer cached.Close()

	if err := cached.SetSync(key, val); err != nil {
		t.Fatalf("SetSync: %v", err)
	}
	if err := cached.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Ordinary snapshot detaches its pooled cachingSnapshotBody on Close and
	// fails closed on all subsequent calls.
	snap := cached.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	if !snap.bodyPooled || snap.cachingSnapshotBody == nil {
		t.Fatalf("expected pooled body on ordinary snapshot: pooled=%v body=%v", snap.bodyPooled, snap.cachingSnapshotBody)
	}
	got, err := snap.GetAppend(key, nil)
	if err != nil || !bytes.Equal(got, val) {
		t.Fatalf("GetAppend=(%q, %v), want (%q, nil)", got, err, val)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if snap.cachingSnapshotBody != nil {
		t.Fatal("expected pooled cachingSnapshotBody to be detached after Close")
	}
	assertSnapshotFailsClosed(t, snap, key)

	// Active iterator delays body detachment until the iterator closes.
	snapIter := cached.AcquireSnapshot()
	if snapIter == nil {
		t.Fatal("AcquireSnapshot(iter) returned nil")
	}
	it, err := snapIter.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	if err := snapIter.Close(); err != nil {
		t.Fatalf("Close(iter snap): %v", err)
	}
	if snapIter.cachingSnapshotBody == nil {
		t.Fatal("body detached while bound iterator still open")
	}
	if err := it.Close(); err != nil {
		t.Fatalf("it.Close: %v", err)
	}
	if snapIter.cachingSnapshotBody != nil {
		t.Fatal("body not detached after last bound iterator closed")
	}
	assertSnapshotFailsClosed(t, snapIter, key)

	// Concurrent readers racing against Close must never panic or data-race.
	for round := 0; round < 64; round++ {
		s := cached.AcquireSnapshot()
		if s == nil {
			t.Fatalf("round %d: AcquireSnapshot returned nil", round)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				var buf [32]byte
				for i := 0; i < 64; i++ {
					switch (id + i) % 5 {
					case 0:
						out, err := s.GetAppend(key, buf[:0])
						if err != nil {
							if !errors.Is(err, backenddb.ErrClosed) {
								t.Errorf("GetAppend unexpected err: %v", err)
								return
							}
						} else if !bytes.Equal(out, val) {
							t.Errorf("GetAppend=%q want %q", out, val)
							return
						}
					case 1:
						out, err := s.Get(key)
						if err != nil {
							if !errors.Is(err, backenddb.ErrClosed) {
								t.Errorf("Get unexpected err: %v", err)
								return
							}
						} else if !bytes.Equal(out, val) {
							t.Errorf("Get=%q want %q", out, val)
							return
						}
					case 2:
						ok, err := s.Has(key)
						if err != nil {
							if !errors.Is(err, backenddb.ErrClosed) {
								t.Errorf("Has unexpected err: %v", err)
								return
							}
						} else if !ok {
							t.Errorf("Has=false want true")
							return
						}
					case 3:
						it, err := s.Iterator(nil, nil)
						if err != nil {
							if !errors.Is(err, backenddb.ErrClosed) {
								t.Errorf("Iterator unexpected err: %v", err)
								return
							}
						} else if it != nil {
							_ = it.Close()
						}
					case 4:
						_ = s.NativeSemanticState()
					}
				}
			}(g)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
		close(start)
		wg.Wait()
		if s.cachingSnapshotBody != nil {
			t.Fatalf("round %d: body not detached after concurrent Close drained", round)
		}
		assertSnapshotFailsClosed(t, s, key)
	}
}

func BenchmarkSnapshotAcquireGetAppendClose(b *testing.B) {
	dir := b.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		b.Fatalf("open backend: %v", err)
	}
	defer backend.Close()

	cached, err := Open(dir, backend, Options{FlushThreshold: 4 << 20})
	if err != nil {
		b.Fatalf("open cached: %v", err)
	}
	defer cached.Close()

	const numKeys = 1024
	keys := make([][]byte, numKeys)
	val := bytes.Repeat([]byte("v"), 64)
	for i := 0; i < numKeys; i++ {
		keys[i] = []byte(fmt.Sprintf("bench-key-%06d", i))
		if err := cached.Set(keys[i], val); err != nil {
			b.Fatalf("Set %d: %v", i, err)
		}
	}
	if err := cached.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}

	b.Run("serial", func(b *testing.B) {
		var dst [128]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			snap := cached.AcquireSnapshot()
			out, err := snap.GetAppend(keys[i&(numKeys-1)], dst[:0])
			if err != nil || len(out) != len(val) {
				b.Fatalf("GetAppend: len=%d err=%v", len(out), err)
			}
			if err := snap.Close(); err != nil {
				b.Fatalf("Close: %v", err)
			}
		}
	})

	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var dst [128]byte
			idx := 0
			for pb.Next() {
				snap := cached.AcquireSnapshot()
				out, err := snap.GetAppend(keys[idx&(numKeys-1)], dst[:0])
				if err != nil || len(out) != len(val) {
					b.Fatalf("GetAppend: len=%d err=%v", len(out), err)
				}
				if err := snap.Close(); err != nil {
					b.Fatalf("Close: %v", err)
				}
				idx++
			}
		})
	})
}
