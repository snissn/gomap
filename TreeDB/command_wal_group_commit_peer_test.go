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

func peerBulkTestOpenCOWDBProfile(t *testing.T, profile Profile) *DB {
	t.Helper()
	opts := OptionsFor(profile, t.TempDir())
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

func peerBulkTestWaitLeaderWaitingPeerCleared(t *testing.T, group *publicCommandWALGroupCommit, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for group.leaderWaitingPeer.Load() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for leaderWaitingPeer=false")
		}
		time.Sleep(100 * time.Microsecond)
	}
}

func peerBulkTestWriteBatch(db *DB, prefix string, ops int, syncWrite bool) error {
	b := db.NewBatch()
	for i := 0; i < ops; i++ {
		key := []byte(fmt.Sprintf("%s-%04d", prefix, i))
		val := []byte(fmt.Sprintf("val-%s-%04d", prefix, i))
		if err := b.Set(key, val); err != nil {
			_ = b.Close()
			return err
		}
	}
	var err error
	if syncWrite {
		err = b.WriteSync()
	} else {
		err = b.Write()
	}
	if closeErr := b.Close(); err == nil && closeErr != nil {
		err = closeErr
	}
	return err
}

func TestPublicCommandWALGroupCommitBulkPeerLimitsMatrix(t *testing.T) {
	if defaultPublicCommandWALGroupDelay != 200*time.Microsecond {
		t.Fatalf("defaultPublicCommandWALGroupDelay=%v, want 200us", defaultPublicCommandWALGroupDelay)
	}
	if defaultPublicCommandWALGroupPeerDelay != 3500*time.Microsecond {
		t.Fatalf("defaultPublicCommandWALGroupPeerDelay=%v, want 3500us", defaultPublicCommandWALGroupPeerDelay)
	}
	if defaultPublicCommandWALGroupPeerMaxDelay != 6*time.Millisecond {
		t.Fatalf("defaultPublicCommandWALGroupPeerMaxDelay=%v, want 6ms", defaultPublicCommandWALGroupPeerMaxDelay)
	}
	if defaultPublicCommandWALGroupBulkMinBytes != 64<<10 {
		t.Fatalf("defaultPublicCommandWALGroupBulkMinBytes=%d, want %d", defaultPublicCommandWALGroupBulkMinBytes, 64<<10)
	}
	if defaultPublicCommandWALGroupBulkPeerDelay != 10*time.Millisecond {
		t.Fatalf("defaultPublicCommandWALGroupBulkPeerDelay=%v, want 10ms", defaultPublicCommandWALGroupBulkPeerDelay)
	}
	if defaultPublicCommandWALGroupBulkPeerMaxDelay != 20*time.Millisecond {
		t.Fatalf("defaultPublicCommandWALGroupBulkPeerMaxDelay=%v, want 20ms", defaultPublicCommandWALGroupBulkPeerMaxDelay)
	}

	cases := []struct {
		name             string
		pendingBytes     int
		peerDelay        time.Duration
		peerMaxDelay     time.Duration
		bulkPeerMinBytes int
		bulkPeerDelay    time.Duration
		bulkPeerMaxDelay time.Duration
		wantBulk         bool
		wantDelay        time.Duration
		wantMaxDelay     time.Duration
	}{
		{
			name:         "DefaultSmallZeroBytes",
			pendingBytes: 0,
			wantBulk:     false,
			wantDelay:    defaultPublicCommandWALGroupPeerDelay,
			wantMaxDelay: defaultPublicCommandWALGroupPeerMaxDelay,
		},
		{
			name:         "DefaultSmallBelowThreshold",
			pendingBytes: defaultPublicCommandWALGroupBulkMinBytes - 1,
			wantBulk:     false,
			wantDelay:    defaultPublicCommandWALGroupPeerDelay,
			wantMaxDelay: defaultPublicCommandWALGroupPeerMaxDelay,
		},
		{
			name:         "DefaultBulkAtThreshold",
			pendingBytes: defaultPublicCommandWALGroupBulkMinBytes,
			wantBulk:     true,
			wantDelay:    defaultPublicCommandWALGroupBulkPeerDelay,
			wantMaxDelay: defaultPublicCommandWALGroupBulkPeerMaxDelay,
		},
		{
			name:         "DefaultBulkAboveThreshold",
			pendingBytes: 2 * defaultPublicCommandWALGroupBulkMinBytes,
			wantBulk:     true,
			wantDelay:    defaultPublicCommandWALGroupBulkPeerDelay,
			wantMaxDelay: defaultPublicCommandWALGroupBulkPeerMaxDelay,
		},
		{
			name:         "ExplicitPeerOverrideWithoutBulkPreservedAboveDefaultBulkMin",
			pendingBytes: 2 * defaultPublicCommandWALGroupBulkMinBytes,
			peerDelay:    40 * time.Millisecond,
			peerMaxDelay: 90 * time.Millisecond,
			wantBulk:     false,
			wantDelay:    40 * time.Millisecond,
			wantMaxDelay: 90 * time.Millisecond,
		},
		{
			name:         "ExplicitPeerDelayOnlyClampsMaxDelay",
			pendingBytes: 2 * defaultPublicCommandWALGroupBulkMinBytes,
			peerDelay:    40 * time.Millisecond,
			wantBulk:     false,
			wantDelay:    40 * time.Millisecond,
			wantMaxDelay: 40 * time.Millisecond,
		},
		{
			name:             "ExplicitBulkMinBytesOnlyBelowThresholdUsesSmallDefaults",
			pendingBytes:     511,
			bulkPeerMinBytes: 512,
			wantBulk:         false,
			wantDelay:        defaultPublicCommandWALGroupPeerDelay,
			wantMaxDelay:     defaultPublicCommandWALGroupPeerMaxDelay,
		},
		{
			name:             "ExplicitBulkMinBytesOnlyAtThresholdUsesBulkDefaults",
			pendingBytes:     512,
			bulkPeerMinBytes: 512,
			wantBulk:         true,
			wantDelay:        defaultPublicCommandWALGroupBulkPeerDelay,
			wantMaxDelay:     defaultPublicCommandWALGroupBulkPeerMaxDelay,
		},
		{
			name:             "ExplicitPeerAndBulkOverridesBelowThreshold",
			pendingBytes:     256,
			peerDelay:        25 * time.Millisecond,
			peerMaxDelay:     55 * time.Millisecond,
			bulkPeerMinBytes: 512,
			bulkPeerDelay:    120 * time.Millisecond,
			bulkPeerMaxDelay: 240 * time.Millisecond,
			wantBulk:         false,
			wantDelay:        25 * time.Millisecond,
			wantMaxDelay:     55 * time.Millisecond,
		},
		{
			name:             "ExplicitPeerAndBulkOverridesAtThreshold",
			pendingBytes:     512,
			peerDelay:        25 * time.Millisecond,
			peerMaxDelay:     55 * time.Millisecond,
			bulkPeerMinBytes: 512,
			bulkPeerDelay:    120 * time.Millisecond,
			bulkPeerMaxDelay: 240 * time.Millisecond,
			wantBulk:         true,
			wantDelay:        120 * time.Millisecond,
			wantMaxDelay:     240 * time.Millisecond,
		},
		{
			name:             "BulkMaxDelayClampedToBulkDelay",
			pendingBytes:     512,
			bulkPeerMinBytes: 512,
			bulkPeerDelay:    150 * time.Millisecond,
			bulkPeerMaxDelay: 80 * time.Millisecond,
			wantBulk:         true,
			wantDelay:        150 * time.Millisecond,
			wantMaxDelay:     150 * time.Millisecond,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := &publicCommandWALGroupCommit{
				pendingBytes:     tc.pendingBytes,
				peerDelay:        tc.peerDelay,
				peerMaxDelay:     tc.peerMaxDelay,
				bulkPeerMinBytes: tc.bulkPeerMinBytes,
				bulkPeerDelay:    tc.bulkPeerDelay,
				bulkPeerMaxDelay: tc.bulkPeerMaxDelay,
			}
			g.mu.Lock()
			gotBulk := g.bulkPeerWaitActiveLocked()
			gotDelay, gotMaxDelay := g.peerWaitLimitsLocked()
			g.mu.Unlock()
			if gotBulk != tc.wantBulk {
				t.Fatalf("bulkPeerWaitActiveLocked()=%v, want %v", gotBulk, tc.wantBulk)
			}
			if gotDelay != tc.wantDelay || gotMaxDelay != tc.wantMaxDelay {
				t.Fatalf("peerWaitLimitsLocked()=(%v, %v), want (%v, %v)", gotDelay, gotMaxDelay, tc.wantDelay, tc.wantMaxDelay)
			}
		})
	}
}

func TestPublicCommandWALGroupCommitBulkPeerSmallStaysOnSmallWindow(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 40 * time.Millisecond
	group.peerMaxDelay = 75 * time.Millisecond
	group.bulkPeerMinBytes = 512
	group.bulkPeerDelay = 300 * time.Millisecond
	group.bulkPeerMaxDelay = 600 * time.Millisecond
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

	errCh := []chan error{make(chan error, 1), make(chan error, 1)}
	go func() {
		errCh[0] <- db.SetSync([]byte("small-bulk-0"), []byte("v0"))
	}()
	peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
	waitStart := time.Now()

	// Second small write (64B + 64B = 128B < 512B bulkPeerMinBytes) arrives
	// inside the 40ms small peerDelay and slides to ~60ms, staying strictly on
	// the small 40ms/75ms window rather than extending to 300ms/600ms.
	peerSlidingTestWaitUntil(waitStart, 20*time.Millisecond)
	go func() {
		errCh[1] <- db.SetSync([]byte("small-bulk-1"), []byte("v1"))
	}()
	peerSlidingTestWaitPendingCount(t, group, 2, 2*time.Second)
	peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
	waitElapsed := time.Since(waitStart)

	for i, ch := range errCh {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("small writer %d failed: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("small writer %d timed out", i)
		}
	}
	releaseHeld()

	if waitElapsed >= 220*time.Millisecond {
		t.Fatalf("small concurrent writes waited %v, expected flush on 40ms/75ms small window well below 300ms bulkPeerDelay", waitElapsed)
	}
	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != 2 {
		t.Fatalf("participants=%d, want 2", got)
	}
	if got := group.triggerTimeout.Load(); got != 1 {
		t.Fatalf("triggerTimeout=%d, want 1", got)
	}
}

func TestPublicCommandWALGroupCommitBulkPeerCoalescingAndImmediateDrain(t *testing.T) {
	t.Run("StaggeredArrivalsAndIntentDrain", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.peerDelay = 25 * time.Millisecond
		group.peerMaxDelay = 50 * time.Millisecond
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 100 * time.Millisecond
		group.bulkPeerMaxDelay = 280 * time.Millisecond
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

		errCh := []chan error{
			make(chan error, 1),
			make(chan error, 1),
			make(chan error, 1),
		}

		// Producer 0 registers 8 ops (8*64 = 512B >= bulkPeerMinBytes).
		go func() {
			errCh[0] <- peerBulkTestWriteBatch(db, "bulk-w0", 8, true)
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
		waitStart := time.Now()

		// Advance past the 50ms small peerMaxDelay (still below 100ms bulkPeerDelay)
		// and prove the leader is still waiting on the bulk window.
		peerSlidingTestWaitUntil(waitStart, 65*time.Millisecond)
		if syncs := group.syncs.Load(); syncs != 0 {
			t.Fatalf("leader synced at small window instead of bulk window: syncs=%d", syncs)
		}
		if !group.leaderWaitingPeer.Load() {
			t.Fatal("expected leaderWaitingPeer=true past small peerMaxDelay for bulk commit")
		}

		// Wave 2 arrives at ~65ms, sliding the bulk quiet target to ~165ms.
		go func() {
			errCh[1] <- peerBulkTestWriteBatch(db, "bulk-w1", 8, true)
		}()
		peerSlidingTestWaitPendingCount(t, group, 2, 2*time.Second)
		releaseOneAnnounced()

		// Advance strictly past initial 100ms bulkPeerDelay (still below ~165ms
		// slid quiet target) and verify the sliding bulk extension holds.
		peerSlidingTestWaitUntil(waitStart, 125*time.Millisecond)
		if syncs := group.syncs.Load(); syncs != 0 {
			t.Fatalf("leader synced early before slid bulk quiet target: syncs=%d", syncs)
		}
		if !group.leaderWaitingPeer.Load() {
			t.Fatal("expected leaderWaitingPeer=true during sliding bulk extension")
		}

		// Wave 3 arrives and draining durableIntents to 0 must wake immediately.
		go func() {
			errCh[2] <- peerBulkTestWriteBatch(db, "bulk-w2", 8, true)
		}()
		peerSlidingTestWaitPendingCount(t, group, 3, 2*time.Second)
		drainAt := time.Now()
		releaseOneAnnounced()
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		wakeElapsed := time.Since(drainAt)

		for i, ch := range errCh {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("bulk producer %d failed: %v", i, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("bulk producer %d timed out", i)
			}
		}
		if wakeElapsed >= 120*time.Millisecond {
			t.Fatalf("leader took %v to exit peer wait after durableIntents drained to 0, expected immediate wake", wakeElapsed)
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
			t.Fatal("leaderWaitingPeer remained true after bulk commit")
		}

		for w := 0; w < 3; w++ {
			key := []byte(fmt.Sprintf("bulk-w%d-0000", w))
			want := []byte(fmt.Sprintf("val-bulk-w%d-0000", w))
			got, err := db.Get(key)
			if err != nil {
				t.Fatalf("Get(%q): %v", key, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("Get(%q)=%q, want %q", key, got, want)
			}
		}
	})

	t.Run("BulkMaxCap", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.peerDelay = 25 * time.Millisecond
		group.peerMaxDelay = 50 * time.Millisecond
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 90 * time.Millisecond
		group.bulkPeerMaxDelay = 190 * time.Millisecond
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
			errCh[0] <- peerBulkTestWriteBatch(db, "bulk-cap-0", 8, true)
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
		waitStart := time.Now()

		arrivalOffsets := []time.Duration{
			45 * time.Millisecond,
			100 * time.Millisecond,
			145 * time.Millisecond,
		}
		for idx, offset := range arrivalOffsets {
			peerSlidingTestWaitUntil(waitStart, offset)
			writerIdx := idx + 1
			go func(i int) {
				errCh[i] <- peerBulkTestWriteBatch(db, fmt.Sprintf("bulk-cap-%d", i), 8, true)
			}(writerIdx)
			peerSlidingTestWaitPendingCount(t, group, writerIdx+1, 2*time.Second)
		}

		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		waitElapsed := time.Since(waitStart)

		for i, ch := range errCh {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("bulk cap writer %d failed: %v", i, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("bulk cap writer %d timed out", i)
			}
		}
		releaseHeld()

		if waitElapsed < 165*time.Millisecond {
			t.Fatalf("bulk capped group exited peer wait in %v, expected wait up to ~190ms bulkPeerMaxDelay", waitElapsed)
		}
		if waitElapsed >= 350*time.Millisecond {
			t.Fatalf("bulk capped group waited %v, expected clean cap near 190ms", waitElapsed)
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
	})

	t.Run("SoloBulkDurableImmediate", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 500 * time.Millisecond
		group.bulkPeerMaxDelay = time.Second
		group.mu.Unlock()

		start := time.Now()
		if err := peerBulkTestWriteBatch(db, "solo-bulk", 8, true); err != nil {
			t.Fatalf("peerBulkTestWriteBatch: %v", err)
		}
		if elapsed := time.Since(start); elapsed >= 250*time.Millisecond {
			t.Fatalf("solo bulk durable write waited %v, expected immediate fast path without bulk peer delay", elapsed)
		}
		if got := group.groups.Load(); got != 1 {
			t.Fatalf("groups=%d, want 1", got)
		}
		if got := group.syncs.Load(); got != 1 {
			t.Fatalf("syncs=%d, want 1", got)
		}
		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
	})
}

func TestPublicCommandWALGroupCommitBulkPeerMidWaitCrossingCapAnchored(t *testing.T) {
	t.Run("DurablePeerCrossesMidWait", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.peerDelay = 50 * time.Millisecond
		group.peerMaxDelay = 90 * time.Millisecond
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 120 * time.Millisecond
		group.bulkPeerMaxDelay = 210 * time.Millisecond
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

		// Writer 0 starts BELOW bulkPeerMinBytes (64B < 512B), entering the small
		// 50ms/90ms peer wait window anchored at waitStart.
		go func() {
			errCh[0] <- db.SetSync([]byte("mid-small-0"), []byte("v0"))
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
		waitStart := time.Now()

		// Writer 1 joins at 20ms with 512B, pushing pendingBytes >= 512B mid-wait.
		// When the 50ms timer fires, runLeader promotes to bulk limits (120ms/210ms)
		// with capDeadline strictly anchored to waitStart+210ms (NOT now+210ms).
		peerSlidingTestWaitUntil(waitStart, 20*time.Millisecond)
		go func() {
			errCh[1] <- peerBulkTestWriteBatch(db, "mid-bulk-1", 8, true)
		}()
		peerSlidingTestWaitPendingCount(t, group, 2, 2*time.Second)

		// At 105ms (strictly past the 90ms small peerMaxDelay, before ~140ms slid
		// bulk target), the leader must still be waiting on the promoted bulk window.
		peerSlidingTestWaitUntil(waitStart, 105*time.Millisecond)
		if syncs := group.syncs.Load(); syncs != 0 {
			t.Fatalf("leader did not promote to bulk window after mid-wait crossing: syncs=%d", syncs)
		}
		if !group.leaderWaitingPeer.Load() {
			t.Fatal("expected leaderWaitingPeer=true past small peerMaxDelay after mid-wait crossing")
		}

		// Writers 2 and 3 arrive at 115ms and 165ms, attempting to push the quiet
		// window to 235ms and 285ms; capDeadline anchored to waitStart+210ms must
		// terminate the wait near 210ms without drifting.
		peerSlidingTestWaitUntil(waitStart, 115*time.Millisecond)
		go func() {
			errCh[2] <- db.SetSync([]byte("mid-small-2"), []byte("v2"))
		}()
		peerSlidingTestWaitPendingCount(t, group, 3, 2*time.Second)

		peerSlidingTestWaitUntil(waitStart, 165*time.Millisecond)
		go func() {
			errCh[3] <- db.SetSync([]byte("mid-small-3"), []byte("v3"))
		}()
		peerSlidingTestWaitPendingCount(t, group, 4, 2*time.Second)
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		waitElapsed := time.Since(waitStart)

		for i, ch := range errCh {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("mid-wait writer %d failed: %v", i, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("mid-wait writer %d timed out", i)
			}
		}
		releaseHeld()

		if waitElapsed < 185*time.Millisecond {
			t.Fatalf("mid-wait crossing exited peer wait in %v, expected anchored bulk cap near 210ms", waitElapsed)
		}
		if waitElapsed >= 350*time.Millisecond {
			t.Fatalf("mid-wait crossing waited %v, capDeadline drifted past waitStart+210ms", waitElapsed)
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
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after mid-wait crossing commit")
		}
	})

	t.Run("RelaxedPeerCrossesMidWaitUsesWaitStartBulkDelay", func(t *testing.T) {
		db := peerBulkTestOpenCOWDBProfile(t, ProfileCommandWALRelaxed)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.peerDelay = 40 * time.Millisecond
		group.peerMaxDelay = 70 * time.Millisecond
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 120 * time.Millisecond
		group.bulkPeerMaxDelay = 260 * time.Millisecond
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

		durableErr := make(chan error, 1)
		relaxedErr := make(chan error, 1)

		go func() {
			durableErr <- db.SetSync([]byte("mid-relaxed-leader"), []byte("v0"))
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
		waitStart := time.Now()

		// A relaxed bulk batch joins mid-wait, crossing bulkPeerMinBytes without
		// advancing pendingLastJoin. On the 40ms timer expiration, runLeader must
		// extend to min(waitStart+120ms, waitStart+260ms) and flush near 120ms
		// without extending to the 260ms cap.
		peerSlidingTestWaitUntil(waitStart, 15*time.Millisecond)
		go func() {
			relaxedErr <- peerBulkTestWriteBatch(db, "mid-relaxed-bulk", 8, false)
		}()
		peerSlidingTestWaitPendingCount(t, group, 2, 2*time.Second)

		peerSlidingTestWaitUntil(waitStart, 85*time.Millisecond)
		if syncs := group.syncs.Load(); syncs != 0 {
			t.Fatalf("leader did not extend to waitStart+bulkPeerDelay after relaxed bulk crossing: syncs=%d", syncs)
		}
		if !group.leaderWaitingPeer.Load() {
			t.Fatal("expected leaderWaitingPeer=true past small peerMaxDelay after relaxed bulk crossing")
		}
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		waitElapsed := time.Since(waitStart)

		for name, ch := range map[string]chan error{"durable": durableErr, "relaxed": relaxedErr} {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("%s writer failed: %v", name, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("%s writer timed out", name)
			}
		}
		releaseHeld()

		if waitElapsed < 100*time.Millisecond {
			t.Fatalf("relaxed bulk crossing exited peer wait in %v, expected wait until waitStart+120ms", waitElapsed)
		}
		if waitElapsed >= 240*time.Millisecond {
			t.Fatalf("relaxed bulk crossing waited %v, expected flush near 120ms without stretching to 260ms cap", waitElapsed)
		}
		if got := group.groups.Load(); got != 1 {
			t.Fatalf("groups=%d, want 1", got)
		}
		if got := group.syncs.Load(); got != 1 {
			t.Fatalf("syncs=%d, want 1", got)
		}
		if got := group.participants.Load(); got != 2 {
			t.Fatalf("participants=%d, want 2", got)
		}
		if got := group.commits.Load(); got != 1 {
			t.Fatalf("commits=%d, want 1", got)
		}
		if got := group.triggerTimeout.Load(); got != 1 {
			t.Fatalf("triggerTimeout=%d, want 1", got)
		}
	})
}

func TestPublicCommandWALGroupCommitBulkPeerImmediateWake(t *testing.T) {
	t.Run("Force", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 500 * time.Millisecond
		group.bulkPeerMaxDelay = time.Second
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
			done <- peerBulkTestWriteBatch(db, "bulk-force", 8, true)
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		forceDone := make(chan error, 1)
		go func() {
			forceDone <- db.forcePublicCommandWALGroupCommit()
		}()
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		wakeElapsed := time.Since(wakeStart)
		select {
		case err := <-forceDone:
			if err != nil {
				t.Fatalf("forcePublicCommandWALGroupCommit: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("forcePublicCommandWALGroupCommit timed out")
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("bulk write: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("bulk write timed out after force")
		}
		if wakeElapsed >= 250*time.Millisecond {
			t.Fatalf("force wake took %v, expected immediate wake well below 500ms bulkPeerDelay", wakeElapsed)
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
			t.Fatal("leaderWaitingPeer remained true after bulk force wake")
		}
	})

	t.Run("MaxCommits", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.maxCommits = 2
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 500 * time.Millisecond
		group.bulkPeerMaxDelay = time.Second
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
			done1 <- peerBulkTestWriteBatch(db, "bulk-maxc-1", 8, true)
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		done2 := make(chan error, 1)
		go func() {
			done2 <- peerBulkTestWriteBatch(db, "bulk-maxc-2", 8, true)
		}()
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		wakeElapsed := time.Since(wakeStart)
		select {
		case err := <-done2:
			if err != nil {
				t.Fatalf("peer bulk write: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("peer bulk write timed out after reaching maxCommits")
		}
		select {
		case err := <-done1:
			if err != nil {
				t.Fatalf("leader bulk write: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("leader bulk write timed out after reaching maxCommits")
		}
		if wakeElapsed >= 250*time.Millisecond {
			t.Fatalf("maxCommits wake took %v, expected immediate wake well below 500ms bulkPeerDelay", wakeElapsed)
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
	})

	t.Run("MaxBytes", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.bulkPeerMinBytes = 512
		group.maxBytes = 1024
		group.bulkPeerDelay = 500 * time.Millisecond
		group.bulkPeerMaxDelay = time.Second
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
			done1 <- peerBulkTestWriteBatch(db, "bulk-maxb-1", 8, true)
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		done2 := make(chan error, 1)
		go func() {
			done2 <- peerBulkTestWriteBatch(db, "bulk-maxb-2", 8, true)
		}()
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		wakeElapsed := time.Since(wakeStart)
		select {
		case err := <-done2:
			if err != nil {
				t.Fatalf("peer bulk write: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("peer bulk write timed out after reaching maxBytes")
		}
		select {
		case err := <-done1:
			if err != nil {
				t.Fatalf("leader bulk write: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("leader bulk write timed out after reaching maxBytes")
		}
		if wakeElapsed >= 250*time.Millisecond {
			t.Fatalf("maxBytes wake took %v, expected immediate wake well below 500ms bulkPeerDelay", wakeElapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.syncs.Load(); got != 1 {
			t.Fatalf("syncs=%d, want 1", got)
		}
		if got := group.participants.Load(); got != 2 {
			t.Fatalf("participants=%d, want 2", got)
		}
		if got := group.triggerBytes.Load(); got != 1 {
			t.Fatalf("triggerBytes=%d, want 1", got)
		}
		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after maxBytes wake")
		}
	})

	t.Run("Close", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 500 * time.Millisecond
		group.bulkPeerMaxDelay = time.Second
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
			done <- peerBulkTestWriteBatch(db, "bulk-close", 8, true)
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		closeDone := make(chan struct{})
		go func() {
			db.closePublicCommandWALGroupCommit()
			close(closeDone)
		}()
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		wakeElapsed := time.Since(wakeStart)
		select {
		case <-closeDone:
		case <-time.After(2 * time.Second):
			t.Fatal("closePublicCommandWALGroupCommit timed out")
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("bulk write during close wake: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("bulk write timed out after closePublicCommandWALGroupCommit")
		}
		if wakeElapsed >= 250*time.Millisecond {
			t.Fatalf("close wake took %v, expected immediate wake well below 500ms bulkPeerDelay", wakeElapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after bulk close wake")
		}
		group.mu.Lock()
		timerNil := group.timer == nil
		group.mu.Unlock()
		if !timerNil {
			t.Fatal("group.timer remained non-nil after closePublicCommandWALGroupCommit")
		}
	})
}
