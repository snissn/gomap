package collections

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestVectorPartitionStorageBarrierV1SerializesAbsoluteAndRelativeRoots(t *testing.T) {
	root := t.TempDir()
	rel := filepath.Join(root, ".")
	entered := make(chan struct{})
	release := make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- WithVectorPartitionStorageBarrierV1(root, func() error { close(entered); <-release; return nil })
	}()
	<-entered
	second := make(chan error, 1)
	go func() { second <- WithVectorPartitionStorageBarrierV1(rel, func() error { return nil }) }()
	select {
	case err := <-second:
		t.Fatalf("relative alias escaped barrier: %v", err)
	default:
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
}

func TestVectorPartitionStorageBarrierWaitHonorsContextV1(t *testing.T) {
	root := t.TempDir()
	entered := make(chan struct{})
	release := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- WithVectorPartitionStorageBarrierV1(root, func() error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	called := false
	if err := WithVectorPartitionStorageBarrierWithContextV1(ctx, root, func() error {
		called = true
		return nil
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("barrier wait err=%v", err)
	}
	if called {
		t.Fatal("canceled barrier callback ran")
	}

	close(release)
	if err := <-holderDone; err != nil {
		t.Fatal(err)
	}
	if err := WithVectorPartitionStorageBarrierWithContextV1(context.Background(), root, func() error {
		called = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Fatal("barrier was not released after canceled waiter")
	}
}

func TestVectorPartitionStorageReadBarrierConcurrentReadersAndWriterExclusion(t *testing.T) {
	root := t.TempDir()
	canonical, err := canonicalVectorPartitionStorageRootV1(root)
	if err != nil {
		t.Fatalf("canonical root: %v", err)
	}

	const readers = 4
	entered := make(chan struct{}, readers)
	releaseReaders := make(chan struct{})
	var closeReadersOnce sync.Once
	closeReaders := func() { closeReadersOnce.Do(func() { close(releaseReaders) }) }
	defer closeReaders()
	var active atomic.Int32
	var maxActive atomic.Int32
	readerErrs := make(chan error, readers)

	for i := 0; i < readers; i++ {
		go func() {
			readerErrs <- withVectorPartitionStorageReadBarrierCanonicalWithContextV1(context.Background(), canonical, func() error {
				cur := active.Add(1)
				for {
					prev := maxActive.Load()
					if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
						break
					}
				}
				entered <- struct{}{}
				<-releaseReaders
				active.Add(-1)
				return nil
			})
		}()
	}

	for i := 0; i < readers; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for concurrent reader %d/%d", i+1, readers)
		}
	}
	if got := maxActive.Load(); got < readers {
		t.Fatalf("expected all %d readers concurrently active, maxActive=%d", readers, got)
	}

	if rel, ok := tryVectorPartitionStorageBarrier(root); ok {
		rel()
		t.Fatal("tryVectorPartitionStorageBarrier succeeded while readers held barrier")
	}

	writerEntered := make(chan struct{})
	releaseWriter := make(chan struct{})
	var closeWriterOnce sync.Once
	closeWriter := func() { closeWriterOnce.Do(func() { close(releaseWriter) }) }
	defer closeWriter()
	writerErr := make(chan error, 1)
	go func() {
		writerErr <- WithVectorPartitionStorageBarrierWithContextV1(context.Background(), root, func() error {
			if active.Load() != 0 {
				return errors.New("writer entered while readers active")
			}
			close(writerEntered)
			<-releaseWriter
			return nil
		})
	}()

	// Wait deterministically until the writer is queued under entry.mu.
	waitDeadline := time.Now().Add(2 * time.Second)
	for {
		vectorPartitionStorageBarriersV1.Lock()
		entry := vectorPartitionStorageBarriersV1.entries[canonical]
		vectorPartitionStorageBarriersV1.Unlock()
		queued := false
		if entry != nil {
			entry.mu.Lock()
			queued = entry.waitingWriters > 0
			entry.mu.Unlock()
		}
		if queued {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatal("timed out waiting for exclusive writer to enter barrier queue")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-writerEntered:
		t.Fatal("writer entered while readers were still active")
	default:
	}

	cancelCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := withVectorPartitionStorageReadBarrierCanonicalWithContextV1(cancelCtx, canonical, func() error { return nil }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded for reader blocked behind queued writer, got %v", err)
	}

	closeReaders()
	for i := 0; i < readers; i++ {
		if err := <-readerErrs; err != nil {
			t.Fatalf("reader error: %v", err)
		}
	}
	select {
	case <-writerEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not enter after readers released")
	}

	closeWriter()
	if err := <-writerErr; err != nil {
		t.Fatalf("writer error: %v", err)
	}

	rel, ok := tryVectorPartitionStorageBarrier(root)
	if !ok {
		t.Fatal("tryVectorPartitionStorageBarrier failed after writer released")
	}
	rel()
}
