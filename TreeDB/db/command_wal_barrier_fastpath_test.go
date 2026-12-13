package db

import (
	"sync/atomic"
	"testing"
)

func TestCommandWALRawBarrierCountFastPath_RegisterUnregisterAndDrain(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOnRelaxed,
		CommandWAL: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	if got := database.commandWALRawBarrierCount.Load(); got != 0 {
		t.Fatalf("initial barrier count=%d want 0", got)
	}
	if err := database.Set([]byte("k0"), []byte("v0")); err != nil {
		t.Fatalf("Set k0: %v", err)
	}

	var calls atomic.Int32
	unreg1 := database.RegisterCommandWALRawPublishBarrier(func() error {
		calls.Add(1)
		return nil
	})
	if got := database.commandWALRawBarrierCount.Load(); got != 1 {
		t.Fatalf("barrier count after register 1=%d want 1", got)
	}
	unreg2 := database.RegisterCommandWALRawPublishBarrier(func() error {
		calls.Add(10)
		return nil
	})
	if got := database.commandWALRawBarrierCount.Load(); got != 2 {
		t.Fatalf("barrier count after register 2=%d want 2", got)
	}

	if err := database.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set k1: %v", err)
	}
	if got := calls.Load(); got != 11 {
		t.Fatalf("barrier calls after Set k1=%d want 11", got)
	}

	unreg1()
	if got := database.commandWALRawBarrierCount.Load(); got != 1 {
		t.Fatalf("barrier count after unreg1=%d want 1", got)
	}
	unreg2()
	if got := database.commandWALRawBarrierCount.Load(); got != 0 {
		t.Fatalf("barrier count after unreg2=%d want 0", got)
	}

	// Idempotent double-unregister must keep count at 0.
	unreg2()
	if got := database.commandWALRawBarrierCount.Load(); got != 0 {
		t.Fatalf("barrier count after duplicate unreg2=%d want 0", got)
	}

	before := calls.Load()
	if err := database.Set([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("Set k2: %v", err)
	}
	if got := calls.Load(); got != before {
		t.Fatalf("barrier invoked after unregister: got %d want %d", got, before)
	}
}
