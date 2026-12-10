package caching

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestCachingDB_AutoCheckpoint_IdleDefersDuringStalledForegroundWrite(t *testing.T) {
	db, err := Open(t.TempDir(), NewMockBackend(), Options{
		FlushThreshold:           16 << 20,
		ValueLogPointerThreshold: 16 << 20,
		JournalLanes:             1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.testSkipVlogCheckpointKick = true

	const idle = 40 * time.Millisecond
	db.StartAutoCheckpoint(0, 0, idle)

	// Seed enough WAL bytes to qualify for idle auto-checkpoint and arm idleTimer.
	seedVal := bytes.Repeat([]byte("w"), 1100<<10)
	if err := db.Set([]byte("seed"), seedVal); err != nil {
		t.Fatalf("Set(seed): %v", err)
	}
	if got, min := db.effectiveWALBytes(), db.minIdleCheckpointWALBytes(); got < min {
		t.Fatalf("seed WAL bytes=%d below idle minimum=%d", got, min)
	}

	// Simulate an in-flight foreground write stalled across multiple idle intervals
	// (e.g., blocked inside write admission or WAL append).
	db.beginForegroundWrite()
	released := false
	defer func() {
		if !released {
			db.endForegroundWrite()
		}
	}()

	// Age lastForegroundWriteUnixNano well past idleInterval so only the
	// in-flight foreground write counter prevents idle firing.
	db.lastForegroundWriteUnixNano.Store(time.Now().Add(-time.Second).UnixNano())
	time.Sleep(withRaceTimeout(4 * idle))

	if count := db.autoCheckpointCount.Load(); count != 0 {
		t.Fatalf("idle auto-checkpoint fired during stalled foreground write: count=%d reason=%q",
			count, autoCheckpointReasonString(db.autoCheckpointLastReason.Load()))
	}

	// Finish the stalled foreground write and verify the re-armed idle timer
	// fires once the DB is genuinely idle.
	db.endForegroundWrite()
	released = true

	deadline := time.Now().Add(withRaceTimeout(2 * time.Second))
	for db.autoCheckpointCount.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("idle auto-checkpoint did not fire after stalled foreground write completed (active=%d)",
				db.activeForegroundWrites.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := autoCheckpointReasonString(db.autoCheckpointLastReason.Load()); got != "idle" {
		t.Fatalf("auto-checkpoint reason=%q want %q", got, "idle")
	}
}

func TestCachingDB_AutoCheckpoint_IdleDefersDuringStalledPrepareNativeProducer(t *testing.T) {
	cache, backend := nativeBridgeFixture(t, false)
	c := cache.cow
	cache.testSkipVlogCheckpointKick = true

	const idle = 40 * time.Millisecond
	cache.SetAutoCheckpointWALBytesHook(func() int64 {
		return cache.minIdleCheckpointWALBytes() + (64 << 10)
	})
	cache.StartAutoCheckpoint(0, 0, idle)

	// Arm idleTimer through the standard write-notification path.
	cache.noteWrite()

	pressure := backenddb.NativeSemanticProducerPressure{
		ConstructionBytes: 75,
		MaxInFlightBytes:  100,
		MaxTotalBytes:     100,
		Sources:           1,
		MaxSources:        8,
	}
	var underPressure atomic.Bool
	underPressure.Store(true)
	enteredPrepare := make(chan struct{}, 1)
	s := &constructionPressureTestState{testSemanticState: newTestSemanticState(nil)}
	s.observe = func(*backenddb.Snapshot) (backenddb.NativeSemanticProducerPressure, error) {
		if underPressure.Load() {
			select {
			case enteredPrepare <- struct{}{}:
			default:
			}
			return pressure, nil
		}
		return backenddb.NativeSemanticProducerPressure{}, nil
	}
	c.cutMu.Lock()
	c.cut.semanticRootSet = s
	c.cutMu.Unlock()

	// Hold nativePressureMu so PrepareNativeProducer stalls > idle inside
	// prepareNativeProducerObservation.
	c.nativePressureMu.Lock()
	muHeld := true
	defer func() {
		if muHeld {
			c.nativePressureMu.Unlock()
		}
	}()

	prepareDone := make(chan error, 1)
	go func() {
		prepareDone <- backend.PrepareNativeProducer()
	}()

	select {
	case <-enteredPrepare:
	case <-time.After(withRaceTimeout(2 * time.Second)):
		t.Fatal("PrepareNativeProducer did not enter pressure observation")
	}
	if got := cache.activeForegroundWrites.Load(); got <= 0 {
		t.Fatalf("activeForegroundWrites=%d want > 0 while PrepareNativeProducer is stalled", got)
	}

	// Age the last foreground write timestamp well past idle so only the
	// in-flight PrepareNativeProducer stall prevents idle firing.
	cache.lastForegroundWriteUnixNano.Store(time.Now().Add(-time.Second).UnixNano())
	time.Sleep(withRaceTimeout(4 * idle))

	if count := cache.autoCheckpointCount.Load(); count != 0 {
		t.Fatalf("idle auto-checkpoint fired during stalled PrepareNativeProducer: count=%d reason=%q",
			count, autoCheckpointReasonString(cache.autoCheckpointLastReason.Load()))
	}

	// Release the stall and clear pressure so PrepareNativeProducer returns cleanly.
	underPressure.Store(false)
	c.nativePressureMu.Unlock()
	muHeld = false

	select {
	case err := <-prepareDone:
		if err != nil {
			t.Fatalf("PrepareNativeProducer: %v", err)
		}
	case <-time.After(withRaceTimeout(2 * time.Second)):
		t.Fatal("PrepareNativeProducer did not finish after releasing nativePressureMu")
	}
	if got := cache.activeForegroundWrites.Load(); got != 0 {
		t.Fatalf("activeForegroundWrites=%d want 0 after PrepareNativeProducer finished", got)
	}

	// Once genuinely idle, the re-armed idle timer must fire.
	deadline := time.Now().Add(withRaceTimeout(2 * time.Second))
	for cache.autoCheckpointCount.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("idle auto-checkpoint did not fire after PrepareNativeProducer completed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := autoCheckpointReasonString(cache.autoCheckpointLastReason.Load()); got != "idle" {
		t.Fatalf("auto-checkpoint reason=%q want %q", got, "idle")
	}
}
