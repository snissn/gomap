package rootpublication

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPhysicalSealReceiptWaitSucceedsAfterCleanDrainAndStop(t *testing.T) {
	coordinator, err := New(Options{
		Publisher: PublisherFunc(func(context.Context, *PreparedRootCandidate) PublishResult {
			return PublishResult{Outcome: PublishSucceeded}
		}),
	})
	if err != nil {
		t.Fatal(err)
	}

	enqueue := func(seq uint64) PhysicalSealReceipt {
		t.Helper()
		token, err := coordinator.AcquireBuilder(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		handoff, err := coordinator.EnqueueBuilt(candidate(t, seq, 1), token)
		if err != nil {
			token.Release()
			t.Fatal(err)
		}
		return handoff.SealReceipt()
	}

	first := enqueue(1)
	second := enqueue(2)

	if err := coordinator.Drain(context.Background()); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if err := coordinator.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}

	if err := first.Wait(context.Background()); err != nil {
		t.Fatalf("first.Wait after clean drain+stop = %v, want nil", err)
	}
	if err := second.Wait(context.Background()); err != nil {
		t.Fatalf("second.Wait after clean drain+stop = %v, want nil", err)
	}
}

func TestPhysicalSealReceiptWaitFailsClosedOnUnsealedOrPoisonedStop(t *testing.T) {
	t.Run("invalid_receipt", func(t *testing.T) {
		var zero PhysicalSealReceipt
		if err := zero.Wait(context.Background()); !errors.Is(err, ErrAcceptedReceipt) {
			t.Fatalf("zero.Wait = %v, want ErrAcceptedReceipt", err)
		}
	})

	t.Run("non_drained_stop", func(t *testing.T) {
		publishStarted := make(chan struct{})
		coordinator, err := New(Options{
			Publisher: PublisherFunc(func(ctx context.Context, _ *PreparedRootCandidate) PublishResult {
				select {
				case <-publishStarted:
				default:
					close(publishStarted)
				}
				<-ctx.Done()
				return PublishResult{Outcome: PublishRetryableFailure, Err: ctx.Err()}
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		token, err := coordinator.AcquireBuilder(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		handoff, err := coordinator.EnqueueBuilt(candidate(t, 1, SoftPendingBytes), token)
		if err != nil {
			token.Release()
			t.Fatal(err)
		}
		receipt := handoff.SealReceipt()
		select {
		case <-publishStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("publisher did not start")
		}
		if err := coordinator.Stop(context.Background()); !errors.Is(err, ErrPublicationStopped) {
			t.Fatalf("stop = %v, want ErrPublicationStopped", err)
		}
		if err := receipt.Wait(context.Background()); !errors.Is(err, ErrClosed) {
			t.Fatalf("receipt.Wait after non-drained stop = %v, want ErrClosed", err)
		}
	})

	t.Run("poisoned_after_seal", func(t *testing.T) {
		fatalErr := errors.New("fatal publish corruption")
		coordinator, err := New(Options{
			Publisher: PublisherFunc(func(_ context.Context, c *PreparedRootCandidate) PublishResult {
				if c.Frontier().CommitSeq() == 1 {
					return PublishResult{Outcome: PublishSucceeded}
				}
				return PublishResult{Outcome: PublishAmbiguous, Err: fatalErr}
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		token1, err := coordinator.AcquireBuilder(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		handoff1, err := coordinator.EnqueueBuilt(candidate(t, 1, 1), token1)
		if err != nil {
			token1.Release()
			t.Fatal(err)
		}
		receipt1 := handoff1.SealReceipt()
		if err := coordinator.Drain(context.Background()); err != nil {
			t.Fatalf("drain seq 1: %v", err)
		}

		token2, err := coordinator.AcquireBuilder(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := coordinator.EnqueueBuilt(candidate(t, 2, SoftPendingBytes), token2); err != nil {
			token2.Release()
			t.Fatal(err)
		}
		if err := coordinator.Drain(context.Background()); !errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("drain poisoned seq 2 = %v, want ErrRecoveryRequired", err)
		}
		_ = coordinator.Stop(context.Background())

		if err := receipt1.Wait(context.Background()); !errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("receipt1.Wait on poisoned coordinator = %v, want ErrRecoveryRequired", err)
		}
	})

	t.Run("drained_after_stop_predicates", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			stopping       bool
			stopped        bool
			durable        uint64
			visible        uint64
			pending        bool
			activeDispatch uint64
			poison         error
			stopErr        error
			handoffErr     error
			wantErr        error
		}{
			{name: "drained_stopped_exact", stopped: true, durable: 2, visible: 2, wantErr: nil},
			{name: "drained_stopped_higher", stopped: true, durable: 3, visible: 3, wantErr: nil},
			{name: "stopping_after_drain", stopping: true, durable: 2, visible: 2, wantErr: nil},
			{name: "uncovered", stopped: true, durable: 1, visible: 1, wantErr: ErrClosed},
			{name: "pending", stopped: true, durable: 3, visible: 3, pending: true, wantErr: ErrClosed},
			{name: "newer_visible", stopping: true, durable: 2, visible: 3, wantErr: ErrClosed},
			{name: "active_dispatch", stopping: true, durable: 3, visible: 3, activeDispatch: 1, wantErr: ErrClosed},
			{name: "failed_handoff", stopped: true, durable: 3, visible: 3, handoffErr: ErrRecoveryHandoffUnavailable, wantErr: ErrClosed},
			{name: "poisoned", stopped: true, durable: 3, visible: 3, poison: ErrRecoveryRequired, wantErr: ErrRecoveryRequired},
			{name: "stop_err", stopped: true, durable: 3, visible: 3, stopErr: ErrPublicationStopped, wantErr: ErrClosed},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := &Coordinator{
					stopping:           tc.stopping,
					stopped:            tc.stopped,
					durable:            Frontier{commitSeq: tc.durable},
					visible:            Frontier{commitSeq: tc.visible},
					activeDispatch:     tc.activeDispatch,
					poison:             tc.poison,
					stopErr:            tc.stopErr,
					recoveryHandoffErr: tc.handoffErr,
				}
				if tc.pending {
					c.pending = make([]pendingEntry, 1)
				}
				receipt := PhysicalSealReceipt{coordinator: c, sequence: 2}
				err := receipt.Wait(context.Background())
				if tc.wantErr == nil {
					if err != nil {
						t.Fatalf("Wait = %v, want nil", err)
					}
					return
				}
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Wait = %v, want %v", err, tc.wantErr)
				}
			})
		}
	})
}
