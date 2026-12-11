package caching

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

func cowNativePressureTestLimits() memtable.COWLimits {
	limits := memtable.DefaultCOWLimits()
	limits.MaxInFlightBytes = 8 << 20
	limits.MaxTotalBytes = 32 << 20
	limits.MaxRetiredBytes = 32 << 20
	limits.MaxGenerationBytes = 4 << 20
	return limits
}

// cowNativePressureEnableAsyncDrainWithoutWorker enables nativePressureDrainEnabled()
// on a durable external-command-WAL fixture without starting the background worker
// goroutine so tests can deterministically inspect nativeReservationFlushCh and
// isolate synchronous foreground materialization counts.
func cowNativePressureEnableAsyncDrainWithoutWorker(t *testing.T, cache *DB) {
	t.Helper()
	cache.autoCheckpointOn.Store(true)
	cache.autoCheckpointWorkerMaxWALBytes.Store(1 << 40)
	if !cache.nativePressureDrainEnabled() {
		t.Fatal("expected nativePressureDrainEnabled() to be true")
	}
	t.Cleanup(func() {
		cache.autoCheckpointOn.Store(false)
		cache.autoCheckpointWorkerMaxWALBytes.Store(0)
	})
}

func cowNativePressureDrainReservationFlushCh(ch chan struct{}) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

func cowNativePressureInstallObserver(cache *DB, observe func(*backenddb.Snapshot) (backenddb.NativeSemanticProducerPressure, error)) *constructionPressureTestState {
	s := &constructionPressureTestState{
		testSemanticState: newTestSemanticState(nil),
		observe:           observe,
	}
	cache.cow.cutMu.Lock()
	cache.cow.cut.semanticRootSet = s
	cache.cow.cutMu.Unlock()
	return s
}

func TestCOWNativePressureMuWakeupDefersSoftPressure(t *testing.T) {
	t.Run("concurrent_peers_skip_redundant_sync_drains_and_signal_async_worker", func(t *testing.T) {
		limits := cowNativePressureTestLimits()
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, limits)
		cowNativePressureEnableAsyncDrainWithoutWorker(t, cache)

		if err := cache.Set([]byte("k0"), []byte("v0")); err != nil {
			t.Fatal(err)
		}

		var drainCalls atomic.Int32
		firstDrainEntered := make(chan struct{})
		releaseFirstDrain := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(releaseFirstDrain) }) }
		defer unblock()
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCalls.Add(1)
			enterOnce.Do(func() {
				close(firstDrainEntered)
				<-releaseFirstDrain
			})
		}

		soft := limits.MaxInFlightBytes - limits.MaxInFlightBytes/4
		hard := limits.MaxInFlightBytes - limits.MaxInFlightBytes/8
		softLease := acquireReservedToTarget(t, cache.cow.budget, soft+64<<10)
		defer softLease.Close()
		hardDeltaLease := acquireReservedToTarget(t, cache.cow.budget, hard+64<<10)
		var hardClosed sync.Once
		closeHard := func() { hardClosed.Do(hardDeltaLease.Close) }
		defer closeHard()

		var peerPrecheckCount atomic.Int32
		peersQueued := make(chan struct{})
		var peersQueuedOnce sync.Once
		const peerCount = 3
		var countPeers atomic.Bool
		cowNativePressureInstallObserver(cache, func(*backenddb.Snapshot) (backenddb.NativeSemanticProducerPressure, error) {
			if countPeers.Load() && peerPrecheckCount.Add(1) >= peerCount {
				peersQueuedOnce.Do(func() { close(peersQueued) })
			}
			return backenddb.NativeSemanticProducerPressure{}, nil
		})

		// Caller #1 enters at hardBytesPressure, takes nativePressureMu, and pauses
		// inside the synchronous materialization.
		type prepareResult struct {
			obs backenddb.NativeProducerObservation
			err error
		}
		firstDone := make(chan prepareResult, 1)
		go func() {
			obs, err := cache.PrepareNativeProducerObservation()
			firstDone <- prepareResult{obs: obs, err: err}
		}()
		select {
		case <-firstDrainEntered:
		case res := <-firstDone:
			t.Fatalf("first caller returned before entering drain: obs=%+v err=%v", res.obs, res.err)
		case <-time.After(8 * time.Second):
			t.Fatal("first caller did not enter synchronous drain")
		}

		// Launch concurrent peers while usage is still at hardBytesPressure so all
		// peers pass the unlocked pre-check and serialize on nativePressureMu.
		countPeers.Store(true)
		peerDone := make(chan prepareResult, peerCount)
		for i := 0; i < peerCount; i++ {
			go func() {
				obs, err := cache.PrepareNativeProducerObservation()
				peerDone <- prepareResult{obs: obs, err: err}
			}()
		}
		select {
		case <-peersQueued:
		case <-time.After(8 * time.Second):
			t.Fatalf("peers did not reach pre-check: count=%d", peerPrecheckCount.Load())
		}
		// Give peers a brief window to park on c.nativePressureMu.Lock() and verify
		// none returned early while Caller #1 holds the lock.
		select {
		case res := <-peerDone:
			t.Fatalf("peer unexpectedly returned while Caller #1 held nativePressureMu: obs=%+v err=%v", res.obs, res.err)
		case <-time.After(25 * time.Millisecond):
		}

		// Simulate Caller #1's drain + concurrent write: logicalSeq advances (so
		// Caller #1 does not remember the state) and usage drops from >=87.5% into
		// the soft range [75%, 87.5%).
		if err := cache.Set([]byte("k-concurrent"), []byte("v-concurrent")); err != nil {
			t.Fatal(err)
		}
		closeHard()
		cowNativePressureDrainReservationFlushCh(cache.nativeReservationFlushCh)

		// Release Caller #1 and wait for all callers to complete.
		unblock()
		select {
		case res := <-firstDone:
			if res.err != nil {
				t.Fatalf("first caller failed: %v", res.err)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("first caller did not finish")
		}
		for i := 0; i < peerCount; i++ {
			select {
			case res := <-peerDone:
				if res.err != nil {
					t.Fatalf("peer %d failed: %v", i, res.err)
				}
				if !res.obs.UnderPressure {
					t.Fatalf("peer %d expected soft UnderPressure=true, got %+v", i, res.obs)
				}
			case <-time.After(8 * time.Second):
				t.Fatalf("peer %d did not finish", i)
			}
		}

		if got := drainCalls.Load(); got != 1 {
			t.Fatalf("woken nativePressureMu peers executed redundant sync drains: got=%d want=1", got)
		}
		select {
		case <-cache.nativeReservationFlushCh:
		default:
			t.Fatal("expected woken soft-pressure peers to signal nativeReservationFlushCh")
		}

		cache.cow.nativePressureMu.Lock()
		remembered := cache.cow.nativePressureRemembered
		cache.cow.nativePressureMu.Unlock()
		if remembered {
			t.Fatal("expected nativePressureRemembered to be cleared on soft-pressure async deferral")
		}

		softLease.Close()
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})

	t.Run("clears_stale_remembered_state_and_respects_drain_floor_hysteresis", func(t *testing.T) {
		limits := cowNativePressureTestLimits()
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, limits)
		cowNativePressureEnableAsyncDrainWithoutWorker(t, cache)

		var drainCalls atomic.Int32
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCalls.Add(1)
		}

		soft := limits.MaxInFlightBytes - limits.MaxInFlightBytes/4
		hard := limits.MaxInFlightBytes - limits.MaxInFlightBytes/8
		softLease := acquireReservedToTarget(t, cache.cow.budget, soft+64<<10)
		defer softLease.Close()

		// Step 1: With reservationDrainFloor==0, waking in [75%, 87.5%) clears stale
		// nativePressureRemembered, skips synchronous drain, and signals async worker.
		{
			hardDeltaLease := acquireReservedToTarget(t, cache.cow.budget, hard+64<<10)
			var precheckSeen atomic.Bool
			precheckCh := make(chan struct{})
			cowNativePressureInstallObserver(cache, func(*backenddb.Snapshot) (backenddb.NativeSemanticProducerPressure, error) {
				if precheckSeen.CompareAndSwap(false, true) {
					close(precheckCh)
				}
				return backenddb.NativeSemanticProducerPressure{}, nil
			})

			cache.cow.nativePressureMu.Lock()
			cache.cow.nativePressureRemembered = true
			cache.cow.nativePressureState = cowNativePressureState{logicalSeq: 999999}
			locked := true
			defer func() {
				if locked {
					cache.cow.nativePressureMu.Unlock()
				}
			}()

			done := make(chan error, 1)
			go func() {
				_, err := cache.PrepareNativeProducerObservation()
				done <- err
			}()
			select {
			case <-precheckCh:
			case <-time.After(8 * time.Second):
				t.Fatal("caller did not reach pre-check")
			}
			select {
			case err := <-done:
				t.Fatalf("caller returned while nativePressureMu was held: %v", err)
			case <-time.After(20 * time.Millisecond):
			}

			hardDeltaLease.Close()
			cowNativePressureDrainReservationFlushCh(cache.nativeReservationFlushCh)
			cache.cow.nativePressureMu.Unlock()
			locked = false

			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("PrepareNativeProducerObservation: %v", err)
				}
			case <-time.After(8 * time.Second):
				t.Fatal("caller did not finish after nativePressureMu unlock")
			}

			if got := drainCalls.Load(); got != 0 {
				t.Fatalf("expected 0 sync drains on soft wake-up, got %d", got)
			}
			select {
			case <-cache.nativeReservationFlushCh:
			default:
				t.Fatal("expected nativeReservationFlushCh signal on soft wake-up")
			}
			cache.cow.nativePressureMu.Lock()
			remembered := cache.cow.nativePressureRemembered
			cache.cow.nativePressureMu.Unlock()
			if remembered {
				t.Fatal("expected stale nativePressureRemembered to be cleared")
			}
		}

		// Step 2: With reservationDrainFloor raised above current soft reservation
		// bytes (and total/retired below soft), waking in [75%, 87.5%) skips
		// synchronous drain and preserves floor hysteresis (no spurious signal).
		{
			cache.cow.reservationDrainFloor.Store(hard)
			hardDeltaLease := acquireReservedToTarget(t, cache.cow.budget, hard+64<<10)
			var precheckSeen atomic.Bool
			precheckCh := make(chan struct{})
			cowNativePressureInstallObserver(cache, func(*backenddb.Snapshot) (backenddb.NativeSemanticProducerPressure, error) {
				if precheckSeen.CompareAndSwap(false, true) {
					close(precheckCh)
				}
				return backenddb.NativeSemanticProducerPressure{}, nil
			})

			cache.cow.nativePressureMu.Lock()
			cache.cow.nativePressureRemembered = true
			locked := true
			defer func() {
				if locked {
					cache.cow.nativePressureMu.Unlock()
				}
			}()

			done := make(chan error, 1)
			go func() {
				_, err := cache.PrepareNativeProducerObservation()
				done <- err
			}()
			select {
			case <-precheckCh:
			case <-time.After(8 * time.Second):
				t.Fatal("caller did not reach pre-check")
			}
			select {
			case err := <-done:
				t.Fatalf("caller returned while nativePressureMu was held: %v", err)
			case <-time.After(20 * time.Millisecond):
			}

			hardDeltaLease.Close()
			cowNativePressureDrainReservationFlushCh(cache.nativeReservationFlushCh)
			cache.cow.nativePressureMu.Unlock()
			locked = false

			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("PrepareNativeProducerObservation: %v", err)
				}
			case <-time.After(8 * time.Second):
				t.Fatal("caller did not finish after nativePressureMu unlock")
			}

			if got := drainCalls.Load(); got != 0 {
				t.Fatalf("expected 0 sync drains with elevated floor, got %d", got)
			}
			select {
			case <-cache.nativeReservationFlushCh:
				t.Fatal("unexpected nativeReservationFlushCh signal below reservationDrainFloor")
			default:
			}
			cache.cow.nativePressureMu.Lock()
			remembered := cache.cow.nativePressureRemembered
			cache.cow.nativePressureMu.Unlock()
			if remembered {
				t.Fatal("expected stale nativePressureRemembered to be cleared with elevated floor")
			}
		}

		softLease.Close()
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})
}

func TestCOWFlushMuWakeupDefersSoftPressure(t *testing.T) {
	t.Run("foreground_caller_waiting_on_flushMu_skips_redundant_drain_in_soft_range", func(t *testing.T) {
		limits := cowNativePressureTestLimits()
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, limits)
		cowNativePressureEnableAsyncDrainWithoutWorker(t, cache)

		if err := cache.Set([]byte("k-flush-soft"), []byte("v-flush-soft")); err != nil {
			t.Fatal(err)
		}

		var drainCalls atomic.Int32
		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
		defer unblock()
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCalls.Add(1)
			enterOnce.Do(func() {
				close(firstEntered)
				<-releaseFirst
			})
		}

		soft := limits.MaxInFlightBytes - limits.MaxInFlightBytes/4
		hard := limits.MaxInFlightBytes - limits.MaxInFlightBytes/8
		softLease := acquireReservedToTarget(t, cache.cow.budget, soft+64<<10)
		defer softLease.Close()
		hardDeltaLease := acquireReservedToTarget(t, cache.cow.budget, hard+64<<10)
		var hardClosed sync.Once
		closeHard := func() { hardClosed.Do(hardDeltaLease.Close) }
		defer closeHard()

		// Simulate an in-progress background reservation drain holding flushMu.
		firstDone := make(chan error, 1)
		go func() {
			firstDone <- cache.materializeCOWPrefix(context.Background(), false, nil, cowReservationPressureMaterialization)
		}()
		select {
		case <-firstEntered:
		case err := <-firstDone:
			t.Fatalf("first drain returned early: %v", err)
		case <-time.After(8 * time.Second):
			t.Fatal("first drain did not enter")
		}

		// Foreground synchronous pressure caller enters at >=87.5% and waits on flushMu.
		secondDone := make(chan error, 1)
		go func() {
			secondDone <- cache.materializeCOWPrefix(context.Background(), false, nil, cowSynchronousPressureMaterialization)
		}()
		select {
		case err := <-secondDone:
			t.Fatalf("foreground caller returned while flushMu was held: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		// Before first drain finishes, drop usage from >=87.5% into soft [75%, 87.5%).
		closeHard()
		cowNativePressureDrainReservationFlushCh(cache.nativeReservationFlushCh)
		unblock()

		select {
		case err := <-firstDone:
			if err != nil {
				t.Fatalf("first drain error: %v", err)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("first drain did not finish")
		}
		select {
		case err := <-secondDone:
			if err != nil {
				t.Fatalf("second drain error: %v", err)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("second drain did not finish")
		}

		if got := drainCalls.Load(); got != 1 {
			t.Fatalf("woken flushMu foreground caller ran redundant sync drain: got=%d want=1", got)
		}
		select {
		case <-cache.nativeReservationFlushCh:
		default:
			t.Fatal("expected woken flushMu caller in soft pressure to signal nativeReservationFlushCh")
		}

		softLease.Close()
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})

	t.Run("without_async_worker_soft_pressure_still_drains_synchronously", func(t *testing.T) {
		limits := cowNativePressureTestLimits()
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, limits)
		if cache.nativePressureDrainEnabled() {
			t.Fatal("expected nativePressureDrainEnabled() to be false")
		}

		if err := cache.Set([]byte("k-flush-noasync"), []byte("v-flush-noasync")); err != nil {
			t.Fatal(err)
		}

		var drainCalls atomic.Int32
		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
		defer unblock()
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCalls.Add(1)
			enterOnce.Do(func() {
				close(firstEntered)
				<-releaseFirst
			})
		}

		soft := limits.MaxInFlightBytes - limits.MaxInFlightBytes/4
		hard := limits.MaxInFlightBytes - limits.MaxInFlightBytes/8
		softLease := acquireReservedToTarget(t, cache.cow.budget, soft+64<<10)
		defer softLease.Close()
		hardDeltaLease := acquireReservedToTarget(t, cache.cow.budget, hard+64<<10)
		var hardClosed sync.Once
		closeHard := func() { hardClosed.Do(hardDeltaLease.Close) }
		defer closeHard()

		firstDone := make(chan error, 1)
		go func() {
			firstDone <- cache.materializeCOWPrefix(context.Background(), false, nil, cowSynchronousPressureMaterialization)
		}()
		select {
		case <-firstEntered:
		case err := <-firstDone:
			t.Fatalf("first drain returned early: %v", err)
		case <-time.After(8 * time.Second):
			t.Fatal("first drain did not enter")
		}

		secondDone := make(chan error, 1)
		go func() {
			secondDone <- cache.materializeCOWPrefix(context.Background(), false, nil, cowSynchronousPressureMaterialization)
		}()
		select {
		case err := <-secondDone:
			t.Fatalf("second caller returned while flushMu was held: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		closeHard()
		unblock()

		if err := <-firstDone; err != nil {
			t.Fatalf("first drain error: %v", err)
		}
		if err := <-secondDone; err != nil {
			t.Fatalf("second drain error: %v", err)
		}
		if got := drainCalls.Load(); got != 2 {
			t.Fatalf("without async worker, soft pressure should still drain synchronously: got=%d want=2", got)
		}

		softLease.Close()
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})
}

func TestCOWNativePressureHardAndNonReservationRemainSynchronous(t *testing.T) {
	t.Run("nativePressureMu_hard_bytes_remains_synchronous", func(t *testing.T) {
		limits := cowNativePressureTestLimits()
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, limits)
		cowNativePressureEnableAsyncDrainWithoutWorker(t, cache)

		if err := cache.Set([]byte("k-hard-mu"), []byte("v-hard-mu")); err != nil {
			t.Fatal(err)
		}

		var drainCalls atomic.Int32
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCalls.Add(1)
		}

		hard := limits.MaxInFlightBytes - limits.MaxInFlightBytes/8
		hardLease := acquireReservedToTarget(t, cache.cow.budget, hard+64<<10)
		defer hardLease.Close()

		var precheckSeen atomic.Bool
		precheckCh := make(chan struct{})
		cowNativePressureInstallObserver(cache, func(*backenddb.Snapshot) (backenddb.NativeSemanticProducerPressure, error) {
			if precheckSeen.CompareAndSwap(false, true) {
				close(precheckCh)
			}
			return backenddb.NativeSemanticProducerPressure{}, nil
		})

		cache.cow.nativePressureMu.Lock()
		locked := true
		defer func() {
			if locked {
				cache.cow.nativePressureMu.Unlock()
			}
		}()

		done := make(chan error, 1)
		go func() {
			_, err := cache.PrepareNativeProducerObservation()
			done <- err
		}()
		select {
		case <-precheckCh:
		case <-time.After(8 * time.Second):
			t.Fatal("caller did not reach pre-check")
		}
		select {
		case err := <-done:
			t.Fatalf("caller returned while nativePressureMu was held: %v", err)
		case <-time.After(20 * time.Millisecond):
		}

		// Keep hardBytesPressure >= 87.5% when unlocking nativePressureMu.
		cache.cow.nativePressureMu.Unlock()
		locked = false

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("PrepareNativeProducerObservation: %v", err)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("caller did not finish")
		}

		if got := drainCalls.Load(); got != 1 {
			t.Fatalf("hard bytes pressure on nativePressureMu wake-up must drain synchronously: got=%d want=1", got)
		}

		hardLease.Close()
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})

	t.Run("nativePressureMu_non_reservation_pressure_remains_synchronous", func(t *testing.T) {
		limits := cowNativePressureTestLimits()
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, limits)
		cowNativePressureEnableAsyncDrainWithoutWorker(t, cache)

		if err := cache.Set([]byte("k-nonres-mu"), []byte("v-nonres-mu")); err != nil {
			t.Fatal(err)
		}

		var drainCalls atomic.Int32
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCalls.Add(1)
		}

		// Keep bytes strictly in soft range [75%, 87.5%), but assert
		// nonReservationPressure via ConstructionBytes.
		soft := limits.MaxInFlightBytes - limits.MaxInFlightBytes/4
		softLease := acquireReservedToTarget(t, cache.cow.budget, soft+64<<10)
		defer softLease.Close()

		var precheckSeen atomic.Bool
		precheckCh := make(chan struct{})
		nonRes := backenddb.NativeSemanticProducerPressure{
			ConstructionBytes: 75,
			MaxInFlightBytes:  100,
			MaxTotalBytes:     100,
			Sources:           1,
			MaxSources:        8,
		}
		cowNativePressureInstallObserver(cache, func(*backenddb.Snapshot) (backenddb.NativeSemanticProducerPressure, error) {
			if precheckSeen.CompareAndSwap(false, true) {
				close(precheckCh)
			}
			return nonRes, nil
		})

		cache.cow.nativePressureMu.Lock()
		locked := true
		defer func() {
			if locked {
				cache.cow.nativePressureMu.Unlock()
			}
		}()

		done := make(chan error, 1)
		go func() {
			_, err := cache.PrepareNativeProducerObservation()
			done <- err
		}()
		select {
		case <-precheckCh:
		case <-time.After(8 * time.Second):
			t.Fatal("caller did not reach pre-check")
		}
		select {
		case err := <-done:
			t.Fatalf("caller returned while nativePressureMu was held: %v", err)
		case <-time.After(20 * time.Millisecond):
		}

		cache.cow.nativePressureMu.Unlock()
		locked = false

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("PrepareNativeProducerObservation: %v", err)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("caller did not finish")
		}

		if got := drainCalls.Load(); got != 1 {
			t.Fatalf("nonReservationPressure on nativePressureMu wake-up must drain synchronously: got=%d want=1", got)
		}

		softLease.Close()
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})

	t.Run("flushMu_hard_bytes_remains_synchronous", func(t *testing.T) {
		limits := cowNativePressureTestLimits()
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, limits)
		cowNativePressureEnableAsyncDrainWithoutWorker(t, cache)

		if err := cache.Set([]byte("k-hard-flush"), []byte("v-hard-flush")); err != nil {
			t.Fatal(err)
		}

		var drainCalls atomic.Int32
		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
		defer unblock()
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCalls.Add(1)
			enterOnce.Do(func() {
				close(firstEntered)
				<-releaseFirst
			})
		}

		hard := limits.MaxInFlightBytes - limits.MaxInFlightBytes/8
		hardLease := acquireReservedToTarget(t, cache.cow.budget, hard+64<<10)
		defer hardLease.Close()

		firstDone := make(chan error, 1)
		go func() {
			firstDone <- cache.materializeCOWPrefix(context.Background(), false, nil, cowReservationPressureMaterialization)
		}()
		select {
		case <-firstEntered:
		case err := <-firstDone:
			t.Fatalf("first drain returned early: %v", err)
		case <-time.After(8 * time.Second):
			t.Fatal("first drain did not enter")
		}

		secondDone := make(chan error, 1)
		go func() {
			secondDone <- cache.materializeCOWPrefix(context.Background(), false, nil, cowSynchronousPressureMaterialization)
		}()
		select {
		case err := <-secondDone:
			t.Fatalf("second caller returned while flushMu was held: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		// Keep hardBytesPressure >= 87.5% when releasing flushMu.
		unblock()

		if err := <-firstDone; err != nil {
			t.Fatalf("first drain error: %v", err)
		}
		if err := <-secondDone; err != nil {
			t.Fatalf("second drain error: %v", err)
		}
		if got := drainCalls.Load(); got != 2 {
			t.Fatalf("hard bytes pressure on flushMu wake-up must drain synchronously: got=%d want=2", got)
		}

		hardLease.Close()
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})

	t.Run("flushMu_non_reservation_pressure_remains_synchronous", func(t *testing.T) {
		limits := cowNativePressureTestLimits()
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, limits)
		cowNativePressureEnableAsyncDrainWithoutWorker(t, cache)

		if err := cache.Set([]byte("k-nonres-flush"), []byte("v-nonres-flush")); err != nil {
			t.Fatal(err)
		}

		var drainCalls atomic.Int32
		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
		defer unblock()
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCalls.Add(1)
			enterOnce.Do(func() {
				close(firstEntered)
				<-releaseFirst
			})
		}

		soft := limits.MaxInFlightBytes - limits.MaxInFlightBytes/4
		softLease := acquireReservedToTarget(t, cache.cow.budget, soft+64<<10)
		defer softLease.Close()

		nonRes := backenddb.NativeSemanticProducerPressure{
			ConstructionBytes: 75,
			MaxInFlightBytes:  100,
			MaxTotalBytes:     100,
			Sources:           1,
			MaxSources:        8,
		}
		cowNativePressureInstallObserver(cache, func(*backenddb.Snapshot) (backenddb.NativeSemanticProducerPressure, error) {
			return nonRes, nil
		})

		firstDone := make(chan error, 1)
		go func() {
			firstDone <- cache.materializeCOWPrefix(context.Background(), false, nil, cowReservationPressureMaterialization)
		}()
		select {
		case <-firstEntered:
		case err := <-firstDone:
			t.Fatalf("first drain returned early: %v", err)
		case <-time.After(8 * time.Second):
			t.Fatal("first drain did not enter")
		}

		secondDone := make(chan error, 1)
		go func() {
			secondDone <- cache.materializeCOWPrefix(context.Background(), false, nil, cowSynchronousPressureMaterialization)
		}()
		select {
		case err := <-secondDone:
			t.Fatalf("second caller returned while flushMu was held: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		unblock()

		if err := <-firstDone; err != nil {
			t.Fatalf("first drain error: %v", err)
		}
		if err := <-secondDone; err != nil {
			t.Fatalf("second drain error: %v", err)
		}
		if got := drainCalls.Load(); got != 2 {
			t.Fatalf("nonReservationPressure on flushMu wake-up must drain synchronously: got=%d want=2", got)
		}

		softLease.Close()
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})
}
