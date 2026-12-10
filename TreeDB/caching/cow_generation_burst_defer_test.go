package caching

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func cowGenBurstDeferTestLimits() memtable.COWLimits {
	limits := memtable.DefaultCOWLimits()
	limits.MaxInFlightBytes = 8 << 20
	limits.MaxTotalBytes = 1 << 30
	limits.MaxRetiredBytes = 1 << 30
	limits.MaxGenerationBytes = 128 << 20
	limits.MaxSources = 32
	limits.MaxGenerations = 64
	return limits
}

func TestCOWGenerationBurstDefer_PressureThresholds(t *testing.T) {
	limits := cowGenBurstDeferTestLimits()
	maintenanceReserved := limits.MaxInFlightBytes / 2
	base := cowNativePressureState{
		stats: memtable.COWStats{
			TotalBytes:    maintenanceReserved + (1 << 20),
			HistoryBytes:  512 << 10,
			ReservedBytes: maintenanceReserved + (256 << 10),
			DeferredBytes: 128 << 10,
			Sources:       4,
			Generations:   4,
		},
		semantic: backenddb.NativeSemanticProducerPressure{
			GenerationUnderPressure: true,
			Sources:                 2,
			MaxSources:              16,
		},
	}
	if !cowGenerationDurableBurstPressureAllowsDeferral(base, limits, maintenanceReserved) {
		t.Fatal("expected deferral allowed when budgets are within headroom and only GenerationUnderPressure is set")
	}

	// Verify 50%..74% TotalBytes and retiredUsed remain deferrable (aligned with
	// 75% softBytesPressure) while >=75% cancels deferral.
	belowSoft := base
	belowSoft.stats.TotalBytes = limits.MaxTotalBytes - limits.MaxTotalBytes/4 - 1
	belowSoft.stats.HistoryBytes = limits.MaxRetiredBytes - limits.MaxRetiredBytes/4 - belowSoft.stats.ReservedBytes - belowSoft.stats.DeferredBytes - 1
	if !cowGenerationDurableBurstPressureAllowsDeferral(belowSoft, limits, maintenanceReserved) {
		t.Fatalf("expected deferral allowed below 75%% soft pressure (state=%+v limits=%+v)", belowSoft, limits)
	}

	cases := []struct {
		name   string
		mutate func(*cowNativePressureState, *memtable.COWLimits, *uint64)
	}{
		{
			name: "total_bytes_at_soft_pressure",
			mutate: func(s *cowNativePressureState, l *memtable.COWLimits, _ *uint64) {
				s.stats.TotalBytes = l.MaxTotalBytes - l.MaxTotalBytes/4
			},
		},
		{
			name: "retired_bytes_at_soft_pressure",
			mutate: func(s *cowNativePressureState, l *memtable.COWLimits, _ *uint64) {
				s.stats.HistoryBytes = l.MaxRetiredBytes - l.MaxRetiredBytes/4
				s.stats.ReservedBytes = 0
				s.stats.DeferredBytes = 0
			},
		},
		{
			name: "retired_bytes_overflow",
			mutate: func(s *cowNativePressureState, _ *memtable.COWLimits, _ *uint64) {
				s.stats.HistoryBytes = math.MaxUint64
				s.stats.ReservedBytes = 1
			},
		},
		{
			name: "usable_in_flight_reserved_at_half_with_maintenance",
			mutate: func(s *cowNativePressureState, l *memtable.COWLimits, maint *uint64) {
				usable := l.MaxInFlightBytes - *maint
				s.stats.ReservedBytes = *maint + usable/2
			},
		},
		{
			name: "in_flight_reserved_at_half_without_maintenance",
			mutate: func(s *cowNativePressureState, l *memtable.COWLimits, maint *uint64) {
				*maint = 0
				s.stats.ReservedBytes = l.MaxInFlightBytes / 2
			},
		},
		{
			name: "maintenance_consumes_all_in_flight",
			mutate: func(_ *cowNativePressureState, l *memtable.COWLimits, maint *uint64) {
				*maint = l.MaxInFlightBytes
			},
		},
		{
			name: "sources_at_half",
			mutate: func(s *cowNativePressureState, l *memtable.COWLimits, _ *uint64) {
				s.stats.Sources = l.MaxSources / 2
			},
		},
		{
			name: "generations_at_half",
			mutate: func(s *cowNativePressureState, l *memtable.COWLimits, _ *uint64) {
				s.stats.Generations = l.MaxGenerations / 2
			},
		},
		{
			name: "semantic_construction_nonzero",
			mutate: func(s *cowNativePressureState, _ *memtable.COWLimits, _ *uint64) {
				s.semantic.ConstructionBytes = 1
			},
		},
		{
			name: "semantic_sources_at_half",
			mutate: func(s *cowNativePressureState, _ *memtable.COWLimits, _ *uint64) {
				s.semantic.Sources = s.semantic.MaxSources / 2
			},
		},
		{
			name: "semantic_max_sources_negative",
			mutate: func(s *cowNativePressureState, _ *memtable.COWLimits, _ *uint64) {
				s.semantic.MaxSources = -1
			},
		},
		{
			name: "zero_sources_limit_nonreservation_pressure",
			mutate: func(_ *cowNativePressureState, l *memtable.COWLimits, _ *uint64) {
				l.MaxSources = 0
			},
		},
		{
			name: "small_generation_limit_below_min",
			mutate: func(_ *cowNativePressureState, l *memtable.COWLimits, _ *uint64) {
				l.MaxGenerationBytes = 64 << 20
			},
		},
		{
			name: "small_total_limit_below_min",
			mutate: func(_ *cowNativePressureState, l *memtable.COWLimits, _ *uint64) {
				l.MaxTotalBytes = 512 << 20
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			l := limits
			m := maintenanceReserved
			tc.mutate(&s, &l, &m)
			if cowGenerationDurableBurstPressureAllowsDeferral(s, l, m) {
				t.Fatalf("expected deferral denied for %s (state=%+v limits=%+v maint=%d)", tc.name, s, l, m)
			}
		})
	}
}

func TestCOWGenerationBurstDefer_DefersActiveBurstThenDrainsWhenQuiet(t *testing.T) {
	cache, backend := nativeDurableBridgeFixtureWithLimits(t, cowGenBurstDeferTestLimits())

	if err := cache.Set([]byte("k-burst"), []byte("v-burst")); err != nil {
		t.Fatal(err)
	}
	if err := cache.rolloverCOWForFlush(); err != nil {
		t.Fatalf("rolloverCOWForFlush: %v", err)
	}
	before := cache.cow.prefix.LogicalFrontiers()
	through := rootpublication.SealedPrefix{LogicalSequence: before.V, CanonicalLSN: before.C}

	var drainCount atomic.Int32
	var firstDrainUnixNano atomic.Int64
	cache.testBeforeCheckpointFrontierDrain = func() {
		if drainCount.Add(1) == 1 {
			firstDrainUnixNano.Store(time.Now().UnixNano())
		}
	}

	// Keep the burst actively writing for ~120ms so the worker defers across
	// the initial flush signal, then let foreground writes go quiet and verify
	// prompt draining right after the ~250ms quiet window.
	cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
	cache.StartAutoCheckpoint(0, 1<<40, 0)
	cache.nativeGenerationFlushCh <- struct{}{}

	time.Sleep(60 * time.Millisecond)
	if got := drainCount.Load(); got != 0 {
		t.Fatalf("durable generation flush drained during active burst after 60ms: count=%d", got)
	}
	if val, err := backend.Get([]byte("k-burst")); err == nil && val != nil {
		t.Fatalf("backend unexpectedly published k-burst=%q while burst was still active", val)
	}

	// Refresh foreground write timestamp once more to prove quiet window slides
	// with continued burst activity, then stop writing.
	lastWrite := time.Now()
	cache.lastForegroundWriteUnixNano.Store(lastWrite.UnixNano())
	time.Sleep(100 * time.Millisecond)
	if got := drainCount.Load(); got != 0 {
		t.Fatalf("durable generation flush drained before quiet window elapsed: count=%d", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := cache.cow.prefix.WaitAccepted(ctx, through); err != nil {
		t.Fatalf("deferred durable generation flush did not drain once quiet: %v", err)
	}
	if drainCount.Load() == 0 {
		t.Fatal("expected generation pressure drain to run after quiet window")
	}
	drainAt := time.Unix(0, firstDrainUnixNano.Load())
	elapsedSinceLastWrite := drainAt.Sub(lastWrite)
	if elapsedSinceLastWrite < cowGenerationDurableBurstQuietWindow-25*time.Millisecond {
		t.Fatalf("drained too early after last write: elapsed=%v want>=%v", elapsedSinceLastWrite, cowGenerationDurableBurstQuietWindow-25*time.Millisecond)
	}
	if elapsedSinceLastWrite > 1500*time.Millisecond {
		t.Fatalf("drained too slowly after quiet window: elapsed=%v", elapsedSinceLastWrite)
	}
	if got, err := backend.Get([]byte("k-burst")); err != nil || string(got) != "v-burst" {
		t.Fatalf("backend k-burst=%q err=%v", got, err)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("checked Close: %v", err)
	}
}

func TestCOWGenerationBurstDefer_FlushSignalOverHalfCancelsDeferralAndDrainsImmediately(t *testing.T) {
	t.Run("direct_state_machine_over_half_total_and_inflight", func(t *testing.T) {
		limits := cowGenBurstDeferTestLimits()
		cache, backend := nativeDurableBridgeFixtureWithLimits(t, limits)

		if err := cache.Set([]byte("k-cancel"), []byte("v-cancel")); err != nil {
			t.Fatal(err)
		}
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatalf("rolloverCOWForFlush: %v", err)
		}

		var drainCount atomic.Int32
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCount.Add(1)
		}

		var state cowGenerationPressureLoopState
		defer state.stop()

		// Step 1: Active burst below 50% defers and marks burstDeferred=true.
		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		state.onFlushSignal(cache)
		if !state.burstDeferred || state.retryCh == nil {
			t.Fatalf("expected burst deferral on initial signal: burstDeferred=%v retryCh=%v", state.burstDeferred, state.retryCh != nil)
		}
		if got := drainCount.Load(); got != 0 {
			t.Fatalf("expected 0 drains while deferred, got %d", got)
		}

		// Step 2: Push producer in-flight reservations across >= 50% of usable
		// in-flight capacity (above maintenanceReserved + usableInFlight/2) and
		// send a fresh flush signal while foreground writes are still active.
		maintenanceReserved := cache.cow.maintenance.Limits().MaxInFlightBytes
		usableInFlight := limits.MaxInFlightBytes - maintenanceReserved
		lease := acquireReservedToTarget(t, cache.cow.budget, maintenanceReserved+usableInFlight/2+64<<10)
		defer lease.Close()

		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		start := time.Now()
		state.onFlushSignal(cache)
		elapsed := time.Since(start)

		if state.burstDeferred || state.retryCh != nil {
			t.Fatalf("expected deferral cleared after >=50%% signal: burstDeferred=%v retryCh=%v", state.burstDeferred, state.retryCh != nil)
		}
		if got := drainCount.Load(); got != 1 {
			t.Fatalf("expected immediate drain on >=50%% signal, got count=%d", got)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("expected immediate drain, took %v", elapsed)
		}
		if got, err := backend.Get([]byte("k-cancel")); err != nil || string(got) != "v-cancel" {
			t.Fatalf("backend k-cancel=%q err=%v", got, err)
		}
		lease.Close()
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})

	t.Run("direct_state_machine_over_half_sources", func(t *testing.T) {
		limits := cowGenBurstDeferTestLimits()
		limits.MaxSources = 8
		limits.MaxGenerations = 64
		cache, backend := nativeDurableBridgeFixtureWithLimits(t, limits)

		if err := cache.Set([]byte("k-src-1"), []byte("v1")); err != nil {
			t.Fatal(err)
		}
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatalf("rollover 1: %v", err)
		}

		var drainCount atomic.Int32
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCount.Add(1)
		}

		var state cowGenerationPressureLoopState
		defer state.stop()

		// Below MaxSources/2 -> defers.
		if got := cache.cow.budget.Stats().Sources; got >= limits.MaxSources/2 {
			t.Fatalf("precondition failed: Sources=%d already >= MaxSources/2=%d", got, limits.MaxSources/2)
		}
		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		state.onFlushSignal(cache)
		if !state.burstDeferred || state.retryCh == nil || drainCount.Load() != 0 {
			t.Fatalf("expected deferral with Sources=%d < MaxSources/2=%d: burstDeferred=%v drains=%d",
				cache.cow.budget.Stats().Sources, limits.MaxSources/2, state.burstDeferred, drainCount.Load())
		}

		// Subsequent rollovers push Sources >= MaxSources/2 -> cancels deferral.
		var lastKey []byte
		for i := 0; cache.cow.budget.Stats().Sources < limits.MaxSources/2 && i < 16; i++ {
			lastKey = []byte(fmt.Sprintf("k-src-%d", i+2))
			if err := cache.Set(lastKey, []byte("v2")); err != nil {
				t.Fatal(err)
			}
			if err := cache.rolloverCOWForFlush(); err != nil {
				t.Fatalf("rollover %d: %v", i+2, err)
			}
		}
		if got := cache.cow.budget.Stats().Sources; got < limits.MaxSources/2 {
			t.Fatalf("expected Sources >= %d after rollovers, got %d", limits.MaxSources/2, got)
		}

		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		state.onFlushSignal(cache)
		if state.burstDeferred || state.retryCh != nil || drainCount.Load() != 1 {
			t.Fatalf("expected immediate drain once Sources>=MaxSources/2: burstDeferred=%v retryCh=%v drains=%d",
				state.burstDeferred, state.retryCh != nil, drainCount.Load())
		}
		if got, err := backend.Get(lastKey); err != nil || string(got) != "v2" {
			t.Fatalf("backend %s=%q err=%v", lastKey, got, err)
		}
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})

	t.Run("worker_loop_cancels_deferral_on_second_signal", func(t *testing.T) {
		limits := cowGenBurstDeferTestLimits()
		limits.MaxSources = 8
		limits.MaxGenerations = 64
		cache, backend := nativeDurableBridgeFixtureWithLimits(t, limits)

		if err := cache.Set([]byte("k-worker-cancel"), []byte("v-worker-cancel")); err != nil {
			t.Fatal(err)
		}
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatalf("rolloverCOWForFlush: %v", err)
		}

		entered := make(chan struct{}, 2)
		cache.testBeforeCheckpointFrontierDrain = func() {
			select {
			case entered <- struct{}{}:
			default:
			}
		}

		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		cache.StartAutoCheckpoint(0, 1<<40, 0)
		cache.nativeGenerationFlushCh <- struct{}{}

		// Confirm initial signal deferred.
		select {
		case <-entered:
			t.Fatal("initial low-pressure signal drained instead of deferring")
		case <-time.After(40 * time.Millisecond):
		}

		// Push Sources >= MaxSources/2 (without hitting softBytesPressure) and
		// signal nativeGenerationFlushCh again while keeping foreground writes
		// fresh so only onFlushSignal can cancel burstDeferred.
		var lastKey []byte
		for i := 0; cache.cow.budget.Stats().Sources < limits.MaxSources/2 && i < 16; i++ {
			lastKey = []byte(fmt.Sprintf("k-worker-cancel-%d", i+2))
			if err := cache.Set(lastKey, []byte("v-worker-cancel-2")); err != nil {
				t.Fatal(err)
			}
			if err := cache.rolloverCOWForFlush(); err != nil {
				t.Fatalf("rollover %d: %v", i+2, err)
			}
		}
		if got := cache.cow.budget.Stats().Sources; got < limits.MaxSources/2 {
			t.Fatalf("expected Sources >= %d, got %d", limits.MaxSources/2, got)
		}
		before := cache.cow.prefix.LogicalFrontiers()
		through := rootpublication.SealedPrefix{LogicalSequence: before.V, CanonicalLSN: before.C}

		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		signalAt := time.Now()
		cache.nativeGenerationFlushCh <- struct{}{}

		select {
		case <-entered:
		case <-time.After(180 * time.Millisecond):
			t.Fatalf("worker did not cancel burst deferral immediately after >=50%% signal")
		}
		if elapsed := time.Since(signalAt); elapsed >= cowGenerationDurableBurstQuietWindow {
			t.Fatalf("worker waited for full quiet window (%v) instead of cancelling deferral", elapsed)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := cache.cow.prefix.WaitAccepted(ctx, through); err != nil {
			t.Fatalf("WaitAccepted: %v", err)
		}
		if got, err := backend.Get(lastKey); err != nil || string(got) != "v-worker-cancel-2" {
			t.Fatalf("backend %s=%q err=%v", lastKey, got, err)
		}
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})
}

func TestCOWGenerationBurstDefer_NeverDefersUnsafeStates(t *testing.T) {
	t.Run("blocked_allocation_never_defers", func(t *testing.T) {
		cache, backend := nativeDurableBridgeFixtureWithLimits(t, cowGenBurstDeferTestLimits())
		if err := cache.Set([]byte("k-blocked"), []byte("v-blocked")); err != nil {
			t.Fatal(err)
		}
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatal(err)
		}
		var drainCount atomic.Int32
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCount.Add(1)
		}

		var state cowGenerationPressureLoopState
		defer state.stop()
		state.blockedAllocation = true
		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		state.maintain(cache)

		if state.burstDeferred {
			t.Fatal("blockedAllocation must never defer")
		}
		if drainCount.Load() != 1 {
			t.Fatalf("expected immediate drain when blockedAllocation=true, got %d", drainCount.Load())
		}
		if got, err := backend.Get([]byte("k-blocked")); err != nil || string(got) != "v-blocked" {
			t.Fatalf("backend k-blocked=%q err=%v", got, err)
		}
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})

	t.Run("refresh_required_never_defers", func(t *testing.T) {
		cache, backend := nativeDurableBridgeFixtureWithLimits(t, cowGenBurstDeferTestLimits())
		if err := cache.Set([]byte("k-refresh"), []byte("v-refresh")); err != nil {
			t.Fatal(err)
		}
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatal(err)
		}
		cache.cow.refreshRequired.Store(true)
		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())

		if delay, ok := cowGenerationDurableBurstDeferRemaining(cache); ok || delay != 0 {
			t.Fatalf("refreshRequired must never defer: ok=%v delay=%v", ok, delay)
		}

		var drainCount atomic.Int32
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCount.Add(1)
		}
		var state cowGenerationPressureLoopState
		defer state.stop()
		state.onFlushSignal(cache)
		if state.burstDeferred || drainCount.Load() != 1 {
			t.Fatalf("expected immediate drain for refreshRequired: burstDeferred=%v drains=%d", state.burstDeferred, drainCount.Load())
		}
		if got, err := backend.Get([]byte("k-refresh")); err != nil || string(got) != "v-refresh" {
			t.Fatalf("backend k-refresh=%q err=%v", got, err)
		}
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})

	t.Run("pending_handoff_never_defers", func(t *testing.T) {
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, cowGenBurstDeferTestLimits())
		if err := cache.Set([]byte("k-handoff"), []byte("v-handoff")); err != nil {
			t.Fatal(err)
		}
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatal(err)
		}
		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		if _, ok := cowGenerationDurableBurstDeferRemaining(cache); !ok {
			t.Fatal("precondition failed: expected deferral allowed before pending handoff")
		}

		cache.flushMu.Lock()
		cache.cow.handoff = &cowFlushHandoff{}
		cache.flushMu.Unlock()
		defer func() {
			cache.flushMu.Lock()
			cache.cow.handoff = nil
			cache.flushMu.Unlock()
		}()

		if delay, ok := cowGenerationDurableBurstDeferRemaining(cache); ok || delay != 0 {
			t.Fatalf("pending handoff must never defer: ok=%v delay=%v", ok, delay)
		}
	})

	t.Run("contended_flush_mu_never_defers_or_blocks", func(t *testing.T) {
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, cowGenBurstDeferTestLimits())
		if err := cache.Set([]byte("k-lock"), []byte("v-lock")); err != nil {
			t.Fatal(err)
		}
		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())

		cache.flushMu.Lock()
		delay, ok := cowGenerationDurableBurstDeferRemaining(cache)
		cache.flushMu.Unlock()
		if ok || delay != 0 {
			t.Fatalf("contended flushMu must not defer: ok=%v delay=%v", ok, delay)
		}
	})

	t.Run("zero_or_future_last_write_never_defers", func(t *testing.T) {
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, cowGenBurstDeferTestLimits())
		cache.lastForegroundWriteUnixNano.Store(0)
		if delay, ok := cowGenerationDurableBurstDeferRemaining(cache); ok || delay != 0 {
			t.Fatalf("zero lastForegroundWriteUnixNano must never defer: ok=%v delay=%v", ok, delay)
		}
		cache.lastForegroundWriteUnixNano.Store(time.Now().Add(time.Second).UnixNano())
		if delay, ok := cowGenerationDurableBurstDeferRemaining(cache); ok || delay != 0 {
			t.Fatalf("future lastForegroundWriteUnixNano must never defer: ok=%v delay=%v", ok, delay)
		}
	})

	t.Run("non_burst_retry_timer_not_cancelled_by_flush_signal", func(t *testing.T) {
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, cowGenBurstDeferTestLimits())
		if err := cache.Set([]byte("k-retry"), []byte("v-retry")); err != nil {
			t.Fatal(err)
		}
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatal(err)
		}
		var drainCount atomic.Int32
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCount.Add(1)
		}

		var state cowGenerationPressureLoopState
		defer state.stop()
		state.armRetry()
		if state.burstDeferred || state.retryCh == nil {
			t.Fatalf("expected non-burst retry timer armed: burstDeferred=%v retryCh=%v", state.burstDeferred, state.retryCh != nil)
		}
		cache.lastForegroundWriteUnixNano.Store(0)
		state.onFlushSignal(cache)
		if state.burstDeferred || state.retryCh == nil || drainCount.Load() != 0 {
			t.Fatalf("onFlushSignal must not cancel non-burst retry timer: burstDeferred=%v retryCh=%v drains=%d",
				state.burstDeferred, state.retryCh != nil, drainCount.Load())
		}
	})
}

func TestCOWGenerationBurstDefer_NoWALFastDefersThenDrainsViaPressureLoop(t *testing.T) {
	t.Run("defers_active_burst_then_drains_when_quiet", func(t *testing.T) {
		cache, backend := nativeNoWALFastBridgeFixtureWithLimits(t, cowGenBurstDeferTestLimits())
		if cache.externalCommandWAL || !cache.relaxedSync {
			t.Fatalf("expected ProfileNoWALFast flags (externalCommandWAL=false, relaxedSync=true), got externalCommandWAL=%v relaxedSync=%v",
				cache.externalCommandWAL, cache.relaxedSync)
		}

		if err := cache.Set([]byte("k-nowal-burst"), []byte("v-nowal-burst")); err != nil {
			t.Fatal(err)
		}
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatalf("rolloverCOWForFlush: %v", err)
		}
		before := cache.cow.prefix.LogicalFrontiers()
		through := rootpublication.SealedPrefix{LogicalSequence: before.V, CanonicalLSN: before.C}

		var drainCount atomic.Int32
		var firstDrainUnixNano atomic.Int64
		cache.testBeforeCheckpointFrontierDrain = func() {
			firstDrainUnixNano.CompareAndSwap(0, time.Now().UnixNano())
			drainCount.Add(1)
		}
		deferredCh := make(chan struct{}, 4)
		cache.testOnCOWGenerationBurstDeferred = func() {
			select {
			case deferredCh <- struct{}{}:
			default:
			}
		}

		const quietSlack = 25 * time.Millisecond
		minQuietWindow := cowGenerationDurableBurstQuietWindow - quietSlack

		firstWrite := time.Now()
		cache.lastForegroundWriteUnixNano.Store(firstWrite.UnixNano())
		if delay, ok := cowGenerationDurableBurstDeferRemaining(cache); !ok || delay <= 0 {
			t.Fatalf("expected no_wal_fast burst deferral during active burst: ok=%v delay=%v", ok, delay)
		}

		cache.StartCOWPressureDrain()
		if !cache.cowPressureDrainOn.Load() || cache.autoCheckpointOn.Load() {
			t.Fatalf("expected cowPressureDrainLoop active without autoCheckpointLoop: drain=%v auto=%v",
				cache.cowPressureDrainOn.Load(), cache.autoCheckpointOn.Load())
		}
		cache.nativeGenerationFlushCh <- struct{}{}

		select {
		case <-deferredCh:
		case <-time.After(2 * time.Second):
			t.Fatal("cowPressureDrainLoop did not arm burst deferral on initial low-pressure signal")
		}

		time.Sleep(60 * time.Millisecond)
		applicableWrite := firstWrite
		if drainCount.Load() > 0 {
			drainAt := time.Unix(0, firstDrainUnixNano.Load())
			if elapsed := drainAt.Sub(firstWrite); elapsed < minQuietWindow {
				t.Fatalf("no_wal_fast generation flush drained during active burst: elapsed=%v want>=%v",
					elapsed, minQuietWindow)
			}
		} else {
			if val, err := backend.Get([]byte("k-nowal-burst")); err == nil && val != nil && drainCount.Load() == 0 {
				t.Fatalf("backend unexpectedly published k-nowal-burst=%q while burst was still active", val)
			}
			// Refresh foreground write timestamp while still inside the first
			// quiet window to prove the quiet window slides with continued burst
			// activity, then stop writing and verify prompt drain once quiet.
			secondWrite := time.Now()
			cache.lastForegroundWriteUnixNano.Store(secondWrite.UnixNano())
			storedAt := time.Now()
			if drainCount.Load() == 0 && storedAt.Sub(firstWrite) < minQuietWindow {
				applicableWrite = secondWrite
			}
			time.Sleep(100 * time.Millisecond)
			if drainCount.Load() > 0 {
				drainAt := time.Unix(0, firstDrainUnixNano.Load())
				if elapsed := drainAt.Sub(applicableWrite); elapsed < minQuietWindow {
					t.Fatalf("no_wal_fast generation flush drained before quiet window elapsed: elapsed=%v want>=%v",
						elapsed, minQuietWindow)
				}
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := cache.cow.prefix.WaitAccepted(ctx, through); err != nil {
			t.Fatalf("deferred no_wal_fast generation flush did not drain once quiet: %v", err)
		}
		if drainCount.Load() == 0 {
			t.Fatal("expected generation pressure drain to run after quiet window")
		}
		drainAt := time.Unix(0, firstDrainUnixNano.Load())
		elapsedSinceLastWrite := drainAt.Sub(applicableWrite)
		if elapsedSinceLastWrite < minQuietWindow {
			t.Fatalf("drained too early after last write: elapsed=%v want>=%v",
				elapsedSinceLastWrite, minQuietWindow)
		}
		if elapsedSinceLastWrite > 1500*time.Millisecond {
			t.Fatalf("drained too slowly after quiet window: elapsed=%v", elapsedSinceLastWrite)
		}
		if got, err := backend.Get([]byte("k-nowal-burst")); err != nil || string(got) != "v-nowal-burst" {
			t.Fatalf("backend k-nowal-burst=%q err=%v", got, err)
		}
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})

	t.Run("pressure_signal_over_half_cancels_deferral_and_drains_immediately", func(t *testing.T) {
		limits := cowGenBurstDeferTestLimits()
		limits.MaxSources = 8
		limits.MaxGenerations = 64
		cache, backend := nativeNoWALFastBridgeFixtureWithLimits(t, limits)
		if cache.externalCommandWAL || !cache.relaxedSync {
			t.Fatalf("expected ProfileNoWALFast flags (externalCommandWAL=false, relaxedSync=true), got externalCommandWAL=%v relaxedSync=%v",
				cache.externalCommandWAL, cache.relaxedSync)
		}

		if err := cache.Set([]byte("k-nowal-cancel"), []byte("v-nowal-cancel")); err != nil {
			t.Fatal(err)
		}
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatalf("rolloverCOWForFlush: %v", err)
		}

		var drainCount atomic.Int32
		entered := make(chan struct{}, 2)
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCount.Add(1)
			select {
			case entered <- struct{}{}:
			default:
			}
		}
		deferredCh := make(chan struct{}, 4)
		cache.testOnCOWGenerationBurstDeferred = func() {
			select {
			case deferredCh <- struct{}{}:
			default:
			}
		}

		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		cache.StartCOWPressureDrain()
		if !cache.cowPressureDrainOn.Load() || cache.autoCheckpointOn.Load() {
			t.Fatalf("expected cowPressureDrainLoop active without autoCheckpointLoop: drain=%v auto=%v",
				cache.cowPressureDrainOn.Load(), cache.autoCheckpointOn.Load())
		}
		cache.nativeGenerationFlushCh <- struct{}{}

		// Deterministically wait for cowPressureDrainLoop to process the initial
		// low-pressure signal and arm burstDeferred before raising pressure.
		select {
		case <-entered:
			t.Fatal("initial low-pressure no_wal_fast signal drained instead of deferring")
		case <-deferredCh:
		case <-time.After(2 * time.Second):
			t.Fatal("cowPressureDrainLoop did not arm burst deferral on initial low-pressure signal")
		}
		if got := drainCount.Load(); got != 0 {
			t.Fatalf("expected 0 drains while deferred, got %d", got)
		}

		// Push Sources >= MaxSources/2 and send a fresh flush signal while
		// foreground writes remain active so onFlushSignal cancels deferral
		// immediately instead of waiting for the quiet window.
		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		var lastKey []byte
		for i := 0; cache.cow.budget.Stats().Sources < limits.MaxSources/2 && i < 16; i++ {
			lastKey = []byte(fmt.Sprintf("k-nowal-cancel-%d", i+2))
			if err := cache.Set(lastKey, []byte("v-nowal-cancel-2")); err != nil {
				t.Fatal(err)
			}
			if err := cache.rolloverCOWForFlush(); err != nil {
				t.Fatalf("rollover %d: %v", i+2, err)
			}
		}
		if got := cache.cow.budget.Stats().Sources; got < limits.MaxSources/2 {
			t.Fatalf("expected Sources >= %d, got %d", limits.MaxSources/2, got)
		}
		before := cache.cow.prefix.LogicalFrontiers()
		through := rootpublication.SealedPrefix{LogicalSequence: before.V, CanonicalLSN: before.C}

		signalAt := time.Now()
		cache.lastForegroundWriteUnixNano.Store(signalAt.UnixNano())
		cache.nativeGenerationFlushCh <- struct{}{}

		select {
		case <-entered:
		case <-time.After(180 * time.Millisecond):
			t.Fatalf("cowPressureDrainLoop did not cancel burst deferral immediately after >=50%% signal")
		}
		if elapsed := time.Since(signalAt); elapsed >= cowGenerationDurableBurstQuietWindow {
			t.Fatalf("cowPressureDrainLoop waited for full quiet window (%v) instead of cancelling deferral", elapsed)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := cache.cow.prefix.WaitAccepted(ctx, through); err != nil {
			t.Fatalf("WaitAccepted: %v", err)
		}
		if got := drainCount.Load(); got == 0 {
			t.Fatalf("expected immediate drain on >=50%% signal, got count=%d", got)
		}
		if got, err := backend.Get(lastKey); err != nil || string(got) != "v-nowal-cancel-2" {
			t.Fatalf("backend %s=%q err=%v", lastKey, got, err)
		}
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})
}

func TestCOWGenerationBurstDefer_RelaxedDefersThenDrainsViaAutoCheckpointLoop(t *testing.T) {
	t.Run("defers_active_burst_then_drains_when_quiet", func(t *testing.T) {
		cache, backend := nativeRelaxedBridgeFixtureWithLimits(t, cowGenBurstDeferTestLimits())
		if !cache.externalCommandWAL || !cache.relaxedSync {
			t.Fatalf("expected command_wal_relaxed flags (externalCommandWAL=true, relaxedSync=true), got externalCommandWAL=%v relaxedSync=%v",
				cache.externalCommandWAL, cache.relaxedSync)
		}

		if err := cache.Set([]byte("k-relaxed-burst"), []byte("v-relaxed-burst")); err != nil {
			t.Fatal(err)
		}
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatalf("rolloverCOWForFlush: %v", err)
		}
		before := cache.cow.prefix.LogicalFrontiers()
		through := rootpublication.SealedPrefix{LogicalSequence: before.V, CanonicalLSN: before.C}

		var drainCount atomic.Int32
		var firstDrainUnixNano atomic.Int64
		cache.testBeforeCheckpointFrontierDrain = func() {
			firstDrainUnixNano.CompareAndSwap(0, time.Now().UnixNano())
			drainCount.Add(1)
		}
		deferredCh := make(chan struct{}, 4)
		cache.testOnCOWGenerationBurstDeferred = func() {
			select {
			case deferredCh <- struct{}{}:
			default:
			}
		}

		const quietSlack = 25 * time.Millisecond
		minQuietWindow := cowGenerationDurableBurstQuietWindow - quietSlack

		firstWrite := time.Now()
		cache.lastForegroundWriteUnixNano.Store(firstWrite.UnixNano())
		if delay, ok := cowGenerationDurableBurstDeferRemaining(cache); !ok || delay <= 0 {
			t.Fatalf("expected command_wal_relaxed burst deferral during active burst: ok=%v delay=%v", ok, delay)
		}

		cache.StartAutoCheckpoint(0, 1<<40, 0)
		if !cache.autoCheckpointOn.Load() || cache.cowPressureDrainOn.Load() {
			t.Fatalf("expected autoCheckpointLoop active without cowPressureDrainLoop: auto=%v drain=%v",
				cache.autoCheckpointOn.Load(), cache.cowPressureDrainOn.Load())
		}
		cache.nativeGenerationFlushCh <- struct{}{}

		select {
		case <-deferredCh:
		case <-time.After(2 * time.Second):
			t.Fatal("autoCheckpointLoop did not arm burst deferral on initial low-pressure signal")
		}

		time.Sleep(60 * time.Millisecond)
		applicableWrite := firstWrite
		if drainCount.Load() > 0 {
			drainAt := time.Unix(0, firstDrainUnixNano.Load())
			if elapsed := drainAt.Sub(firstWrite); elapsed < minQuietWindow {
				t.Fatalf("command_wal_relaxed generation flush drained during active burst: elapsed=%v want>=%v",
					elapsed, minQuietWindow)
			}
		} else {
			if val, err := backend.Get([]byte("k-relaxed-burst")); err == nil && val != nil && drainCount.Load() == 0 {
				t.Fatalf("backend unexpectedly published k-relaxed-burst=%q while burst was still active", val)
			}
			// Refresh foreground write timestamp while still inside the first
			// quiet window to prove the quiet window slides with continued burst
			// activity, then stop writing and verify prompt drain once quiet.
			secondWrite := time.Now()
			cache.lastForegroundWriteUnixNano.Store(secondWrite.UnixNano())
			storedAt := time.Now()
			if drainCount.Load() == 0 && storedAt.Sub(firstWrite) < minQuietWindow {
				applicableWrite = secondWrite
			}
			time.Sleep(100 * time.Millisecond)
			if drainCount.Load() > 0 {
				drainAt := time.Unix(0, firstDrainUnixNano.Load())
				if elapsed := drainAt.Sub(applicableWrite); elapsed < minQuietWindow {
					t.Fatalf("command_wal_relaxed generation flush drained before quiet window elapsed: elapsed=%v want>=%v",
						elapsed, minQuietWindow)
				}
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := cache.cow.prefix.WaitAccepted(ctx, through); err != nil {
			t.Fatalf("deferred command_wal_relaxed generation flush did not drain once quiet: %v", err)
		}
		if drainCount.Load() == 0 {
			t.Fatal("expected generation pressure drain to run after quiet window")
		}
		drainAt := time.Unix(0, firstDrainUnixNano.Load())
		elapsedSinceLastWrite := drainAt.Sub(applicableWrite)
		if elapsedSinceLastWrite < minQuietWindow {
			t.Fatalf("drained too early after last write: elapsed=%v want>=%v",
				elapsedSinceLastWrite, minQuietWindow)
		}
		if elapsedSinceLastWrite > 1500*time.Millisecond {
			t.Fatalf("drained too slowly after quiet window: elapsed=%v", elapsedSinceLastWrite)
		}
		if got, err := backend.Get([]byte("k-relaxed-burst")); err != nil || string(got) != "v-relaxed-burst" {
			t.Fatalf("backend k-relaxed-burst=%q err=%v", got, err)
		}
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})

	t.Run("pressure_signal_over_half_cancels_deferral_and_drains_immediately", func(t *testing.T) {
		limits := cowGenBurstDeferTestLimits()
		limits.MaxSources = 8
		limits.MaxGenerations = 64
		cache, backend := nativeRelaxedBridgeFixtureWithLimits(t, limits)
		if !cache.externalCommandWAL || !cache.relaxedSync {
			t.Fatalf("expected command_wal_relaxed flags (externalCommandWAL=true, relaxedSync=true), got externalCommandWAL=%v relaxedSync=%v",
				cache.externalCommandWAL, cache.relaxedSync)
		}

		if err := cache.Set([]byte("k-relaxed-cancel"), []byte("v-relaxed-cancel")); err != nil {
			t.Fatal(err)
		}
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatalf("rolloverCOWForFlush: %v", err)
		}

		var drainCount atomic.Int32
		entered := make(chan struct{}, 2)
		cache.testBeforeCheckpointFrontierDrain = func() {
			drainCount.Add(1)
			select {
			case entered <- struct{}{}:
			default:
			}
		}
		deferredCh := make(chan struct{}, 4)
		cache.testOnCOWGenerationBurstDeferred = func() {
			select {
			case deferredCh <- struct{}{}:
			default:
			}
		}

		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		cache.StartAutoCheckpoint(0, 1<<40, 0)
		if !cache.autoCheckpointOn.Load() || cache.cowPressureDrainOn.Load() {
			t.Fatalf("expected autoCheckpointLoop active without cowPressureDrainLoop: auto=%v drain=%v",
				cache.autoCheckpointOn.Load(), cache.cowPressureDrainOn.Load())
		}
		cache.nativeGenerationFlushCh <- struct{}{}

		// Deterministically wait for autoCheckpointLoop to process the initial
		// low-pressure signal and arm burstDeferred before raising pressure.
		select {
		case <-entered:
			t.Fatal("initial low-pressure command_wal_relaxed signal drained instead of deferring")
		case <-deferredCh:
		case <-time.After(2 * time.Second):
			t.Fatal("autoCheckpointLoop did not arm burst deferral on initial low-pressure signal")
		}
		if got := drainCount.Load(); got != 0 {
			t.Fatalf("expected 0 drains while deferred, got %d", got)
		}

		// Push Sources >= MaxSources/2 and send a fresh flush signal while
		// foreground writes remain active so onFlushSignal cancels deferral
		// immediately instead of waiting for the quiet window.
		cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
		var lastKey []byte
		for i := 0; cache.cow.budget.Stats().Sources < limits.MaxSources/2 && i < 16; i++ {
			lastKey = []byte(fmt.Sprintf("k-relaxed-cancel-%d", i+2))
			if err := cache.Set(lastKey, []byte("v-relaxed-cancel-2")); err != nil {
				t.Fatal(err)
			}
			if err := cache.rolloverCOWForFlush(); err != nil {
				t.Fatalf("rollover %d: %v", i+2, err)
			}
		}
		if got := cache.cow.budget.Stats().Sources; got < limits.MaxSources/2 {
			t.Fatalf("expected Sources >= %d, got %d", limits.MaxSources/2, got)
		}
		before := cache.cow.prefix.LogicalFrontiers()
		through := rootpublication.SealedPrefix{LogicalSequence: before.V, CanonicalLSN: before.C}

		signalAt := time.Now()
		cache.lastForegroundWriteUnixNano.Store(signalAt.UnixNano())
		cache.nativeGenerationFlushCh <- struct{}{}

		select {
		case <-entered:
		case <-time.After(180 * time.Millisecond):
			t.Fatalf("autoCheckpointLoop did not cancel burst deferral immediately after >=50%% signal")
		}
		if elapsed := time.Since(signalAt); elapsed >= cowGenerationDurableBurstQuietWindow {
			t.Fatalf("autoCheckpointLoop waited for full quiet window (%v) instead of cancelling deferral", elapsed)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := cache.cow.prefix.WaitAccepted(ctx, through); err != nil {
			t.Fatalf("WaitAccepted: %v", err)
		}
		if got := drainCount.Load(); got == 0 {
			t.Fatalf("expected immediate drain on >=50%% signal, got count=%d", got)
		}
		if got, err := backend.Get(lastKey); err != nil || string(got) != "v-relaxed-cancel-2" {
			t.Fatalf("backend %s=%q err=%v", lastKey, got, err)
		}
		if err := cache.Close(); err != nil {
			t.Fatalf("checked Close: %v", err)
		}
	})
}
