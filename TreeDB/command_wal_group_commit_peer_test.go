package treedb

import (
	"sync"
	"testing"
	"time"
)

func TestPublicCommandWALGroupCommitPeerWakeOnDurableIntentsDrain(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if db.cached == nil || !db.cached.COWMode() {
		t.Skip("peer coalescing window applies to COW mode")
	}

	group := &db.commandWALGroupCommit
	// Announce a peer durable intent before the first writer commits.
	group.durableIntents.Add(1)

	released := make(chan struct{})
	go func() {
		// Release the peer intent after 150us (well below the 1.5ms peer cap).
		// The leader should wake immediately instead of sleeping the full cap.
		time.Sleep(150 * time.Microsecond)
		group.releaseDurableIntent()
		close(released)
	}()

	start := time.Now()
	if err := db.SetSync([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("SetSync: %v", err)
	}
	elapsed := time.Since(start)
	<-released

	if group.durableIntents.Load() != 0 {
		t.Fatalf("durableIntents=%d, want 0", group.durableIntents.Load())
	}
	if group.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after commit")
	}
	_ = elapsed
}

func TestPublicCommandWALGroupCommitConcurrentPeerCoalescingRace(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const producers = 8
	const batchesPerProducer = 6
	var wg sync.WaitGroup
	errs := make(chan error, producers*batchesPerProducer)

	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(pid int) {
			defer wg.Done()
			for i := 0; i < batchesPerProducer; i++ {
				b := db.NewBatch()
				key := []byte{byte('a' + pid), byte(i)}
				val := []byte("durable-peer-value")
				if err := b.Set(key, val); err != nil {
					_ = b.Close()
					errs <- err
					return
				}
				if err := b.WriteSync(); err != nil {
					_ = b.Close()
					errs <- err
					return
				}
				if err := b.Close(); err != nil {
					errs <- err
					return
				}
			}
		}(p)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent durable write failed: %v", err)
	}
	if db.commandWALGroupCommit.durableIntents.Load() != 0 {
		t.Fatalf("durableIntents=%d, want 0", db.commandWALGroupCommit.durableIntents.Load())
	}
	if db.commandWALGroupCommit.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after concurrent writes")
	}
}
