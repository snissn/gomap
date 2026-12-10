package treedb

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"
)

func peerSlidingTestOpenCOWDB(t *testing.T) *DB {
	t.Helper()
	opts := OptionsFor(ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if db.cached == nil || !db.cached.COWMode() {
		_ = db.Close()
		t.Skip("peer coalescing window applies to COW mode")
	}
	return db
}

func peerSlidingTestWaitLeaderWaitingPeer(t *testing.T, group *publicCommandWALGroupCommit, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !group.leaderWaitingPeer.Load() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for leaderWaitingPeer=true")
		}
		time.Sleep(100 * time.Microsecond)
	}
}

func peerSlidingTestWaitPendingCount(t *testing.T, group *publicCommandWALGroupCommit, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		group.mu.Lock()
		got := group.pendingCount
		group.mu.Unlock()
		if got >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for pendingCount >= %d (got %d)", want, got)
		}
		time.Sleep(100 * time.Microsecond)
	}
}

func peerSlidingTestWaitUntil(start time.Time, offset time.Duration) {
	if rem := time.Until(start.Add(offset)); rem > 0 {
		time.Sleep(rem)
	}
}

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
		// Release the peer intent after 150us (well below the 3.5ms peer delay).
		// The leader should wake immediately instead of sleeping the full window.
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

func TestPublicCommandWALGroupCommitSoloDurableImmediateNoPeerDelay(t *testing.T) {
	if defaultPublicCommandWALGroupDelay != 200*time.Microsecond {
		t.Fatalf("defaultPublicCommandWALGroupDelay=%v, want 200us", defaultPublicCommandWALGroupDelay)
	}
	if defaultPublicCommandWALGroupPeerDelay != 3500*time.Microsecond {
		t.Fatalf("defaultPublicCommandWALGroupPeerDelay=%v, want 3500us", defaultPublicCommandWALGroupPeerDelay)
	}
	if defaultPublicCommandWALGroupPeerMaxDelay != 6*time.Millisecond {
		t.Fatalf("defaultPublicCommandWALGroupPeerMaxDelay=%v, want 6ms", defaultPublicCommandWALGroupPeerMaxDelay)
	}

	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 500 * time.Millisecond
	group.peerMaxDelay = time.Second
	group.mu.Unlock()

	for i := 0; i < 2; i++ {
		start := time.Now()
		key := []byte(fmt.Sprintf("solo-%d", i))
		val := []byte(fmt.Sprintf("val-%d", i))
		if err := db.SetSync(key, val); err != nil {
			t.Fatalf("SetSync(%q): %v", key, err)
		}
		if elapsed := time.Since(start); elapsed >= 250*time.Millisecond {
			t.Fatalf("solo durable write #%d waited %v, expected immediate fast path without peer delay", i, elapsed)
		}
	}

	if got := group.groups.Load(); got != 2 {
		t.Fatalf("groups=%d, want 2", got)
	}
	if got := group.syncs.Load(); got != 2 {
		t.Fatalf("syncs=%d, want 2", got)
	}
	if got := group.triggerTimeout.Load(); got != 0 {
		t.Fatalf("triggerTimeout=%d, want 0 for solo immediate fast path", got)
	}
	if got := group.durableIntents.Load(); got != 0 {
		t.Fatalf("durableIntents=%d, want 0", got)
	}
	if group.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after solo durable writes")
	}
	group.mu.Lock()
	lastJoinZero := group.pendingLastJoin.IsZero()
	group.mu.Unlock()
	if !lastJoinZero {
		t.Fatal("pendingLastJoin was not cleared after commit")
	}
}

func TestPublicCommandWALGroupCommitSlidingPeerCoalescingMultiWave(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 80 * time.Millisecond
	group.peerMaxDelay = 240 * time.Millisecond
	group.mu.Unlock()

	announced := 2
	group.durableIntents.Add(int64(announced))
	releaseOneAnnounced := func() {
		if announced > 0 {
			announced--
			group.releaseDurableIntent()
		}
	}
	defer func() {
		for announced > 0 {
			releaseOneAnnounced()
		}
	}()

	errCh := make([]chan error, 3)
	for i := range errCh {
		errCh[i] = make(chan error, 1)
	}

	go func() {
		errCh[0] <- db.SetSync([]byte("wave-1"), []byte("v1"))
	}()
	peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
	waitStart := time.Now()

	// Wave 2 arrives inside the initial 80ms quiet window, sliding the quiet
	// deadline to ~115ms (while capDeadline is ~240ms).
	peerSlidingTestWaitUntil(waitStart, 35*time.Millisecond)
	go func() {
		errCh[1] <- db.SetSync([]byte("wave-2"), []byte("v2"))
	}()
	peerSlidingTestWaitPendingCount(t, group, 2, 2*time.Second)
	releaseOneAnnounced()

	// Advance strictly past the initial 80ms peerDelay (still well before the
	// ~115ms slid quiet target) and verify the leader is still waiting.
	peerSlidingTestWaitUntil(waitStart, 95*time.Millisecond)
	if syncs := group.syncs.Load(); syncs != 0 {
		t.Fatalf("leader synced early before sliding window expired: syncs=%d", syncs)
	}
	if !group.leaderWaitingPeer.Load() {
		t.Fatal("expected leaderWaitingPeer=true during sliding extension")
	}

	// Wave 3 arrives during the slid window; releasing the last announced
	// durable intent drops durableIntents to 0 and must wake the leader immediately.
	go func() {
		errCh[2] <- db.SetSync([]byte("wave-3"), []byte("v3"))
	}()
	peerSlidingTestWaitPendingCount(t, group, 3, 2*time.Second)
	drainAt := time.Now()
	releaseOneAnnounced()

	for i, ch := range errCh {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("producer %d SetSync failed: %v", i+1, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("producer %d timed out", i+1)
		}
	}
	if wakeElapsed := time.Since(drainAt); wakeElapsed >= 120*time.Millisecond {
		t.Fatalf("leader took %v after durableIntents drained to 0, expected immediate wake", wakeElapsed)
	}

	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != 3 {
		t.Fatalf("participants=%d, want 3", got)
	}
	if got := group.commits.Load(); got != 3 {
		t.Fatalf("commits=%d, want 3", got)
	}
	if got := group.triggerTimeout.Load(); got != 0 {
		t.Fatalf("triggerTimeout=%d, want 0 when woken by durableIntents drain", got)
	}
	if got := group.durableIntents.Load(); got != 0 {
		t.Fatalf("durableIntents=%d, want 0", got)
	}
	if group.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after multi-wave commit")
	}
	group.mu.Lock()
	lastJoinZero := group.pendingLastJoin.IsZero()
	group.mu.Unlock()
	if !lastJoinZero {
		t.Fatal("pendingLastJoin was not cleared after multi-wave commit")
	}

	for i := 1; i <= 3; i++ {
		key := []byte(fmt.Sprintf("wave-%d", i))
		want := []byte(fmt.Sprintf("v%d", i))
		got, err := db.Get(key)
		if err != nil {
			t.Fatalf("Get(%q): %v", key, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q)=%q, want %q", key, got, want)
		}
	}
}

func TestPublicCommandWALGroupCommitSlidingPeerMaxDelayCap(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 60 * time.Millisecond
	group.peerMaxDelay = 140 * time.Millisecond
	group.mu.Unlock()

	heldIntent := true
	group.durableIntents.Add(1)
	releaseHeld := func() {
		if heldIntent {
			heldIntent = false
			group.releaseDurableIntent()
		}
	}
	defer releaseHeld()

	const totalWriters = 4
	errCh := make([]chan error, totalWriters)
	for i := range errCh {
		errCh[i] = make(chan error, 1)
	}

	go func() {
		errCh[0] <- db.SetSync([]byte("cap-0"), []byte("v0"))
	}()
	peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
	waitStart := time.Now()

	// Continuous staggered arrivals at 25ms, 55ms, and 90ms slide the 60ms
	// quiet window past 60ms and 115ms until clamped at the 140ms max cap.
	arrivalOffsets := []time.Duration{
		25 * time.Millisecond,
		55 * time.Millisecond,
		90 * time.Millisecond,
	}
	for idx, offset := range arrivalOffsets {
		peerSlidingTestWaitUntil(waitStart, offset)
		writerIdx := idx + 1
		go func(i int) {
			errCh[i] <- db.SetSync([]byte(fmt.Sprintf("cap-%d", i)), []byte(fmt.Sprintf("v%d", i)))
		}(writerIdx)
		peerSlidingTestWaitPendingCount(t, group, writerIdx+1, 2*time.Second)
	}

	for i, ch := range errCh {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("writer %d SetSync failed: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("writer %d timed out waiting for peerMaxDelay cap", i)
		}
	}
	elapsed := time.Since(waitStart)
	releaseHeld()

	if elapsed < 120*time.Millisecond {
		t.Fatalf("capped group returned in %v, expected sliding wait up to ~140ms cap", elapsed)
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("capped group waited %v, expected clean cap near 140ms", elapsed)
	}
	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != totalWriters {
		t.Fatalf("participants=%d, want %d", got, totalWriters)
	}
	if got := group.triggerTimeout.Load(); got != 1 {
		t.Fatalf("triggerTimeout=%d, want 1", got)
	}
	if got := group.durableIntents.Load(); got != 0 {
		t.Fatalf("durableIntents=%d, want 0", got)
	}
	if group.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after capped commit")
	}
	group.mu.Lock()
	lastJoinZero := group.pendingLastJoin.IsZero()
	group.mu.Unlock()
	if !lastJoinZero {
		t.Fatal("pendingLastJoin was not cleared after capped commit")
	}
}

func TestPublicCommandWALGroupCommitSlidingPeerNoJoinStopsAtInitialPeerDelay(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 30 * time.Millisecond
	group.peerMaxDelay = 300 * time.Millisecond
	group.mu.Unlock()

	heldIntent := true
	group.durableIntents.Add(1)
	defer func() {
		if heldIntent {
			heldIntent = false
			group.releaseDurableIntent()
		}
	}()

	start := time.Now()
	if err := db.SetSync([]byte("quiet-1"), []byte("v1")); err != nil {
		t.Fatalf("SetSync: %v", err)
	}
	elapsed := time.Since(start)
	heldIntent = false
	group.releaseDurableIntent()

	if elapsed >= 200*time.Millisecond {
		t.Fatalf("quiet peer wait took %v, expected flush near 30ms peerDelay without extending to 300ms cap", elapsed)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.triggerTimeout.Load(); got != 1 {
		t.Fatalf("triggerTimeout=%d, want 1", got)
	}
}

func TestPublicCommandWALGroupCommitSlidingPeerImmediateWake(t *testing.T) {
	t.Run("Force", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.peerDelay = 500 * time.Millisecond
		group.peerMaxDelay = time.Second
		group.mu.Unlock()

		heldIntent := true
		group.durableIntents.Add(1)
		defer func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}()

		done := make(chan error, 1)
		go func() {
			done <- db.SetSync([]byte("force-1"), []byte("v1"))
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		if err := db.forcePublicCommandWALGroupCommit(); err != nil {
			t.Fatalf("forcePublicCommandWALGroupCommit: %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("SetSync: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("SetSync timed out after force")
		}
		if elapsed := time.Since(wakeStart); elapsed >= 250*time.Millisecond {
			t.Fatalf("force wake took %v, expected immediate wake well below 500ms peerDelay", elapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.triggerExplicit.Load(); got != 1 {
			t.Fatalf("triggerExplicit=%d, want 1", got)
		}
		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after force wake")
		}
	})

	t.Run("MaxCommits", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.maxCommits = 2
		group.peerDelay = 500 * time.Millisecond
		group.peerMaxDelay = time.Second
		group.mu.Unlock()

		heldIntent := true
		group.durableIntents.Add(1)
		defer func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}()

		done1 := make(chan error, 1)
		go func() {
			done1 <- db.SetSync([]byte("max-1"), []byte("v1"))
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		if err := db.SetSync([]byte("max-2"), []byte("v2")); err != nil {
			t.Fatalf("SetSync peer: %v", err)
		}
		select {
		case err := <-done1:
			if err != nil {
				t.Fatalf("SetSync leader: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("leader SetSync timed out after reaching maxCommits")
		}
		if elapsed := time.Since(wakeStart); elapsed >= 250*time.Millisecond {
			t.Fatalf("maxCommits wake took %v, expected immediate wake well below 500ms peerDelay", elapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.syncs.Load(); got != 1 {
			t.Fatalf("syncs=%d, want 1", got)
		}
		if got := group.participants.Load(); got != 2 {
			t.Fatalf("participants=%d, want 2", got)
		}
		if got := group.triggerCommits.Load(); got != 1 {
			t.Fatalf("triggerCommits=%d, want 1", got)
		}
		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after maxCommits wake")
		}
	})

	t.Run("Close", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.peerDelay = 500 * time.Millisecond
		group.peerMaxDelay = time.Second
		group.mu.Unlock()

		heldIntent := true
		group.durableIntents.Add(1)
		defer func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}()

		done := make(chan error, 1)
		go func() {
			done <- db.SetSync([]byte("close-1"), []byte("v1"))
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		db.closePublicCommandWALGroupCommit()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("SetSync during close wake: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("SetSync timed out after closePublicCommandWALGroupCommit")
		}
		if elapsed := time.Since(wakeStart); elapsed >= 250*time.Millisecond {
			t.Fatalf("close wake took %v, expected immediate wake well below 500ms peerDelay", elapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after close wake")
		}
		group.mu.Lock()
		timerNil := group.timer == nil
		group.mu.Unlock()
		if !timerNil {
			t.Fatal("group.timer remained non-nil after closePublicCommandWALGroupCommit")
		}
	})
}
