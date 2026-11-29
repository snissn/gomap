package caching

import (
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

type cowHandoffCompleterTestState struct {
	*testSemanticState
	failHandoff atomic.Bool
	completed   atomic.Int32
}

func (s *cowHandoffCompleterTestState) PrepareRollover() (backenddb.NativeSemanticState, error) {
	s.Retain()
	return s, nil
}

func (s *cowHandoffCompleterTestState) PrepareHandoff(latest backenddb.NativeSemanticState, _ *backenddb.Snapshot) (backenddb.NativeSemanticState, error) {
	if s.failHandoff.Load() {
		return nil, memtable.ErrCOWCapacity
	}
	latest.Retain()
	return latest, nil
}

func (s *cowHandoffCompleterTestState) CompleteHandoff() {
	s.completed.Add(1)
}

func TestCOWInstallPreparedBasisCallsCompleteHandoffWhileOldCutRetained(t *testing.T) {
	cache, backend := nativeBridgeFixture(t, false)
	capture, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	state := &cowHandoffCompleterTestState{testSemanticState: nativeBridgeState(t, capture)}
	state.cleanup.Work = state
	result, err := backend.WriteNativePublication(&backenddb.NativePreparedPublication{
		Basis:         capture.State(),
		State:         state,
		StartSequence: capture.LogicalSequence(),
	}, nil, false)
	if err != nil || !result.LogicalInstalled {
		t.Fatalf("WriteNativePublication=%+v err=%v", result, err)
	}
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cache.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}

	// Retain a concurrent reader cut so old.frozenSemanticRootSet cannot drain
	// during the checkpoint handoff.
	heldCut := cache.cow.retainCut()
	if heldCut == nil {
		t.Fatal("failed to retain active cut")
	}

	if err := cache.Checkpoint(); err != nil {
		_ = cache.cow.releaseCut(heldCut)
		t.Fatalf("Checkpoint: %v", err)
	}
	if got := state.completed.Load(); got != 1 {
		_ = cache.cow.releaseCut(heldCut)
		t.Fatalf("CompleteHandoff calls=%d want 1 while reader still holds old cut", got)
	}
	if state.calls != 0 {
		_ = cache.cow.releaseCut(heldCut)
		t.Fatalf("FinishSemanticCleanup ran prematurely while cut retained: calls=%d", state.calls)
	}

	if err := cache.cow.releaseCut(heldCut); err != nil {
		t.Fatalf("releaseCut: %v", err)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestCOWInstallPreparedBasisSkipsCompleteHandoffOnHandoffFailure(t *testing.T) {
	cache, backend := nativeBridgeFixture(t, false)
	capture, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	state := &cowHandoffCompleterTestState{testSemanticState: nativeBridgeState(t, capture)}
	state.cleanup.Work = state
	state.failHandoff.Store(true)
	result, err := backend.WriteNativePublication(&backenddb.NativePreparedPublication{
		Basis:         capture.State(),
		State:         state,
		StartSequence: capture.LogicalSequence(),
	}, nil, false)
	if err != nil || !result.LogicalInstalled {
		t.Fatalf("WriteNativePublication=%+v err=%v", result, err)
	}
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cache.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := cache.Checkpoint(); err == nil {
		t.Fatal("expected Checkpoint to fail when PrepareHandoff refuses")
	}
	if got := state.completed.Load(); got != 0 {
		t.Fatalf("CompleteHandoff called %d times on failed handoff, want 0", got)
	}
	_ = cache.Close()
}
