package db

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
)

func stagedWAL7449OpenDB(t testing.TB, dir string, lanes int, profile DurabilityProfile) *DB {
	t.Helper()
	opts := Options{
		Dir:                    dir,
		CommandWAL:             true,
		JournalLanes:           lanes,
		DisableBackgroundPrune: true,
	}
	if profile != "" {
		opts.ResolvedProfile = profile
		if profile == ProfileCommandWALDurable {
			opts.Durability = DurabilityDurable
		} else {
			opts.Durability = DurabilityWALOnRelaxed
		}
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(lanes=%d, profile=%q): %v", lanes, profile, err)
	}
	return d
}

func stagedWAL7449Payload(tb testing.TB, key, val string) []byte {
	tb.Helper()
	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{
		{
			Op:    commitlog.RawKVOpSet,
			Key:   []byte(key),
			Value: []byte(val),
		},
	})
	if err != nil {
		tb.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	return payload
}

func TestCommandWALStagedRelaxed7449_BasicAndBarrierOrdering(t *testing.T) {
	for _, lanes := range []int{1, 4} {
		t.Run(fmt.Sprintf("lanes=%d", lanes), func(t *testing.T) {
			d := stagedWAL7449OpenDB(t, t.TempDir(), lanes, ProfileCommandWALRelaxed)
			defer func() { _ = d.Close() }()

			// Nil intent is a no-op.
			if lsn, err := d.AppendStagedCommandWALIntent(nil, false); err != nil || lsn != 0 {
				t.Fatalf("AppendStagedCommandWALIntent(nil, false) = (%d, %v), want (0, nil)", lsn, err)
			}

			// Acquire a staging guard and verify a concurrent un-staged append
			// waits behind the guard while the staged append completes first.
			guard, err := d.LockCommandWALStagingGuardV1()
			if err != nil {
				t.Fatalf("LockCommandWALStagingGuardV1: %v", err)
			}

			var barrierCalled atomic.Bool
			unregister := d.RegisterCommandWALRawPublishBarrier(func() error {
				barrierCalled.Store(true)
				return nil
			})
			defer unregister()

			otherIntent, err := d.NewCommandWALIntent(
				commitlog.CommandKindRawKVBatch,
				commitlog.CommandScopeRawKV,
				commitlog.PayloadFormatRawKVBatchV1,
				stagedWAL7449Payload(t, "k-other", "v-other"),
			)
			if err != nil {
				t.Fatalf("NewCommandWALIntent(other): %v", err)
			}

			otherDone := make(chan struct {
				lsn uint64
				err error
			}, 1)
			go func() {
				lsn, appendErr := d.AppendCommandWALIntent(otherIntent, false)
				otherDone <- struct {
					lsn uint64
					err error
				}{lsn: lsn, err: appendErr}
			}()

			stagedIntent, err := d.NewCommandWALIntent(
				commitlog.CommandKindRawKVBatch,
				commitlog.CommandScopeRawKV,
				commitlog.PayloadFormatRawKVBatchV1,
				stagedWAL7449Payload(t, "k-staged", "v-staged"),
			)
			if err != nil {
				t.Fatalf("NewCommandWALIntent(staged): %v", err)
			}

			stagedLSN, err := guard.Append(stagedIntent, false)
			if err != nil {
				guard.Release()
				t.Fatalf("guard.Append(staged, false): %v", err)
			}
			if stagedLSN == 0 {
				guard.Release()
				t.Fatal("stagedLSN == 0, want non-zero")
			}
			if !stagedIntent.staged() {
				guard.Release()
				t.Fatal("stagedIntent.staged() = false, want true")
			}
			if stagedIntent.AssignedLSN() != stagedLSN {
				guard.Release()
				t.Fatalf("AssignedLSN()=%d, want %d", stagedIntent.AssignedLSN(), stagedLSN)
			}

			// Re-calling AppendStagedCommandWALIntent(stagedIntent, false) must be
			// idempotent and return the same LSN without appending a duplicate frame.
			againLSN, err := d.AppendStagedCommandWALIntent(stagedIntent, false)
			if err != nil || againLSN != stagedLSN {
				guard.Release()
				t.Fatalf("idempotent AppendStagedCommandWALIntent = (%d, %v), want (%d, nil)", againLSN, err, stagedLSN)
			}
			if gotNext := d.CommandWALNextLSN(); gotNext != stagedLSN+1 {
				guard.Release()
				t.Fatalf("CommandWALNextLSN()=%d, want %d", gotNext, stagedLSN+1)
			}

			guard.Release()

			otherRes := <-otherDone
			if otherRes.err != nil {
				t.Fatalf("concurrent AppendCommandWALIntent: %v", otherRes.err)
			}
			if otherRes.lsn != stagedLSN+1 {
				t.Fatalf("concurrent AppendCommandWALIntent lsn=%d, want %d (ordered after staged guard)", otherRes.lsn, stagedLSN+1)
			}
			if !barrierCalled.Load() {
				t.Fatal("expected concurrent AppendCommandWALIntent to run raw publish barrier")
			}
		})
	}
}

func TestCommandWALStagedRelaxed7449_ReadOnlyRejected(t *testing.T) {
	dir := t.TempDir()
	d := stagedWAL7449OpenDB(t, dir, 1, ProfileCommandWALRelaxed)
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ro, err := Open(Options{
		Dir:             dir,
		ReadOnly:        true,
		CommandWAL:      true,
		ResolvedProfile: ProfileCommandWALRelaxed,
		Durability:      DurabilityWALOnRelaxed,
	})
	if err != nil {
		t.Fatalf("Open(ReadOnly): %v", err)
	}
	defer func() { _ = ro.Close() }()

	if lsn, err := ro.AppendStagedCommandWALIntent(nil, false); !errors.Is(err, ErrReadOnly) || lsn != 0 {
		t.Fatalf("read-only AppendStagedCommandWALIntent = (%d, %v), want (0, ErrReadOnly)", lsn, err)
	}
}

func TestCommandWALStagedRelaxed7449_PublicationPoisonedRejected(t *testing.T) {
	for _, lanes := range []int{1, 4} {
		t.Run(fmt.Sprintf("lanes=%d", lanes), func(t *testing.T) {
			d := stagedWAL7449OpenDB(t, t.TempDir(), lanes, ProfileCommandWALRelaxed)
			defer func() { _ = d.Close() }()

			d.publicationPoisoned.Store(true)

			intent, err := d.NewCommandWALIntent(
				commitlog.CommandKindRawKVBatch,
				commitlog.CommandScopeRawKV,
				commitlog.PayloadFormatRawKVBatchV1,
				stagedWAL7449Payload(t, "k-pub-poison", "v-pub-poison"),
			)
			if err != nil {
				t.Fatalf("NewCommandWALIntent: %v", err)
			}
			_, err = d.AppendStagedCommandWALIntent(intent, false)
			if !errors.Is(err, ErrRecoveryRequired) {
				t.Fatalf("AppendStagedCommandWALIntent with publicationPoisoned err = %v, want ErrRecoveryRequired", err)
			}
		})
	}
}

func TestCommandWALStagedRelaxed7449_DurableSyncEscalation(t *testing.T) {
	t.Run("durable_profile_escalates_relaxed_arg", func(t *testing.T) {
		for _, lanes := range []int{1, 4} {
			t.Run(fmt.Sprintf("lanes=%d", lanes), func(t *testing.T) {
				d := stagedWAL7449OpenDB(t, t.TempDir(), lanes, ProfileCommandWALDurable)
				defer func() { _ = d.Close() }()

				intent, err := d.NewCommandWALIntent(
					commitlog.CommandKindRawKVBatch,
					commitlog.CommandScopeRawKV,
					commitlog.PayloadFormatRawKVBatchV1,
					stagedWAL7449Payload(t, "k-durable", "v-durable"),
				)
				if err != nil {
					t.Fatalf("NewCommandWALIntent: %v", err)
				}
				lsn, err := d.AppendStagedCommandWALIntent(intent, false)
				if err != nil {
					t.Fatalf("AppendStagedCommandWALIntent: %v", err)
				}
				if lsn == 0 {
					t.Fatal("lsn == 0")
				}
				if durable := d.commandWALDurableLSN.Load(); durable < lsn {
					t.Fatalf("commandWALDurableLSN=%d < lsn=%d; syncOnPublish escalation failed", durable, lsn)
				}
				if syncs := commandWALTestStatUint64(t, d.Stats(), "treedb.command_wal.file_sync.calls_total"); syncs == 0 {
					t.Fatalf("expected file_sync.calls_total > 0 under ProfileCommandWALDurable")
				}
			})
		}
	})

	t.Run("existing_relaxed_escalates_with_barrier_on_sync", func(t *testing.T) {
		for _, lanes := range []int{1, 4} {
			t.Run(fmt.Sprintf("lanes=%d", lanes), func(t *testing.T) {
				d := stagedWAL7449OpenDB(t, t.TempDir(), lanes, ProfileCommandWALRelaxed)
				defer func() { _ = d.Close() }()

				intent, err := d.NewCommandWALIntent(
					commitlog.CommandKindRawKVBatch,
					commitlog.CommandScopeRawKV,
					commitlog.PayloadFormatRawKVBatchV1,
					stagedWAL7449Payload(t, "k-esc", "v-esc"),
				)
				if err != nil {
					t.Fatalf("NewCommandWALIntent: %v", err)
				}
				lsn, err := d.AppendStagedCommandWALIntent(intent, false)
				if err != nil {
					t.Fatalf("AppendStagedCommandWALIntent(false): %v", err)
				}
				if durable := d.commandWALDurableLSN.Load(); durable >= lsn {
					t.Fatalf("relaxed append unexpectedly marked durable=%d >= lsn=%d", durable, lsn)
				}

				gotLSN, err := d.AppendStagedCommandWALIntent(intent, true)
				if err != nil {
					t.Fatalf("AppendStagedCommandWALIntent(true): %v", err)
				}
				if gotLSN != lsn {
					t.Fatalf("escalated lsn=%d, want original %d", gotLSN, lsn)
				}
				if intent.inner.coveredRange[0].First != lsn || intent.inner.coveredRange[0].Last <= lsn {
					t.Fatalf("coveredRange=%+v, want First=%d Last>%d", intent.inner.coveredRange[0], lsn, lsn)
				}
				if durable := d.commandWALDurableLSN.Load(); durable < intent.inner.coveredRange[0].Last {
					t.Fatalf("commandWALDurableLSN=%d < barrier=%d", durable, intent.inner.coveredRange[0].Last)
				}
			})
		}
	})
}

func TestCommandWALStagedRelaxed7449_PoisonAndErrorPropagation(t *testing.T) {
	for _, lanes := range []int{1, 4} {
		t.Run(fmt.Sprintf("lanes=%d", lanes), func(t *testing.T) {
			d := stagedWAL7449OpenDB(t, t.TempDir(), lanes, ProfileCommandWALRelaxed)
			defer func() { _ = d.Close() }()

			first, err := d.NewCommandWALIntent(
				commitlog.CommandKindRawKVBatch,
				commitlog.CommandScopeRawKV,
				commitlog.PayloadFormatRawKVBatchV1,
				stagedWAL7449Payload(t, "k-poison-1", "v1"),
			)
			if err != nil {
				t.Fatalf("NewCommandWALIntent(1): %v", err)
			}

			d.testFailCommandWALFlush.Store(true)
			lsn, err := d.AppendStagedCommandWALIntent(first, false)
			d.testFailCommandWALFlush.Store(false)
			if !errors.Is(err, errTestCommandWALFlushFailpoint) {
				t.Fatalf("AppendStagedCommandWALIntent flush fail err=%v, want %v", err, errTestCommandWALFlushFailpoint)
			}
			if lsn != 0 {
				t.Fatalf("AppendStagedCommandWALIntent on error returned lsn=%d, want 0", lsn)
			}
			if first.AssignedLSN() == 0 {
				t.Fatal("expected first.AssignedLSN() != 0 after post-append flush failure")
			}
			if !d.commandWALFlushPoisoned.Load() {
				t.Fatal("expected commandWALFlushPoisoned=true after post-append flush failure")
			}

			// Re-appending the already-assigned intent must fail closed with ErrRecoveryRequired.
			if _, err := d.AppendStagedCommandWALIntent(first, false); !errors.Is(err, ErrRecoveryRequired) {
				t.Fatalf("re-append poisoned intent err=%v, want ErrRecoveryRequired", err)
			}

			// A fresh intent must also fail closed with ErrRecoveryRequired.
			second, err := d.NewCommandWALIntent(
				commitlog.CommandKindRawKVBatch,
				commitlog.CommandScopeRawKV,
				commitlog.PayloadFormatRawKVBatchV1,
				stagedWAL7449Payload(t, "k-poison-2", "v2"),
			)
			if err != nil {
				t.Fatalf("NewCommandWALIntent(2): %v", err)
			}
			if _, err := d.AppendStagedCommandWALIntent(second, false); !errors.Is(err, ErrRecoveryRequired) {
				t.Fatalf("fresh intent on poisoned DB err=%v, want ErrRecoveryRequired", err)
			}
		})
	}
}

func TestCommandWALStagedRelaxed7449_ReopenRecovery(t *testing.T) {
	for _, lanes := range []int{1, 4} {
		t.Run(fmt.Sprintf("lanes=%d", lanes), func(t *testing.T) {
			dir := t.TempDir()
			d := stagedWAL7449OpenDB(t, dir, lanes, ProfileCommandWALRelaxed)

			const count = 32
			for i := 0; i < count; i++ {
				intent, err := d.NewTrustedCommandWALIntent(
					commitlog.CommandKindRawKVBatch,
					commitlog.CommandScopeRawKV,
					commitlog.PayloadFormatRawKVBatchV1,
					stagedWAL7449Payload(t, fmt.Sprintf("k-%03d", i), fmt.Sprintf("val-%03d", i)),
				)
				if err != nil {
					t.Fatalf("NewTrustedCommandWALIntent(%d): %v", i, err)
				}
				lsn, err := d.AppendStagedCommandWALIntent(intent, false)
				if err != nil {
					t.Fatalf("AppendStagedCommandWALIntent(%d): %v", i, err)
				}
				if lsn != uint64(i+1) {
					t.Fatalf("lsn=%d, want %d", lsn, i+1)
				}
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			reopened := stagedWAL7449OpenDB(t, dir, lanes, ProfileCommandWALRelaxed)
			defer func() { _ = reopened.Close() }()

			for i := 0; i < count; i++ {
				key := []byte(fmt.Sprintf("k-%03d", i))
				want := []byte(fmt.Sprintf("val-%03d", i))
				got, err := reopened.Get(key)
				if err != nil {
					t.Fatalf("reopened.Get(%q): %v", key, err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("reopened.Get(%q) = %q, want %q", key, got, want)
				}
			}
		})
	}
}

func TestCommandWALStagedRelaxed7449_ConcurrentRace(t *testing.T) {
	d := stagedWAL7449OpenDB(t, t.TempDir(), 4, ProfileCommandWALRelaxed)
	defer func() { _ = d.Close() }()

	payload := stagedWAL7449Payload(t, "k-race", "v-race-payload-0123456789")
	const workers = 8
	const iters = 64

	var wg sync.WaitGroup
	wg.Add(workers)
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				intent, err := d.NewTrustedCommandWALIntent(
					commitlog.CommandKindRawKVBatch,
					commitlog.CommandScopeRawKV,
					commitlog.PayloadFormatRawKVBatchV1,
					payload,
				)
				if err != nil {
					errCh <- err
					return
				}
				guard, err := d.LockCommandWALStagingGuardV1()
				if err != nil {
					errCh <- err
					return
				}
				lsn, err := guard.Append(intent, false)
				guard.Release()
				if err != nil {
					errCh <- err
					return
				}
				if lsn == 0 || !intent.staged() {
					errCh <- fmt.Errorf("invalid staged append result: lsn=%d staged=%v", lsn, intent.staged())
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent staged append failed: %v", err)
	}
	if got := d.CommandWALNextLSN(); got != uint64(workers*iters+1) {
		t.Fatalf("CommandWALNextLSN()=%d, want %d", got, workers*iters+1)
	}
}

func BenchmarkAppendStagedCommandWALIntentRelaxed7449(b *testing.B) {
	payload := stagedWAL7449Payload(b, "doc/00000001", "updated-document-payload-for-staged-command-wal-relaxed-bench-0123456789abcdef")

	for _, lanes := range []int{1, 4} {
		b.Run(fmt.Sprintf("lanes=%d/serial", lanes), func(b *testing.B) {
			d := stagedWAL7449OpenDB(b, b.TempDir(), lanes, ProfileCommandWALRelaxed)
			defer func() { _ = d.Close() }()

			intent := &CommandWALIntent{
				inner: commandWALBatchIntent{
					kind:                  commitlog.CommandKindRawKVBatch,
					scope:                 commitlog.CommandScopeRawKV,
					payloadFormat:         commitlog.PayloadFormatRawKVBatchV1,
					payload:               payload,
					trustedPayload:        true,
					trustedNoExternalRIDs: true,
				},
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				intent.inner.lsn = 0
				intent.inner.staged = false
				intent.inner.coveredRange[0] = CommandWALLSNRange{}
				if _, err := d.AppendStagedCommandWALIntent(intent, false); err != nil {
					b.Fatalf("AppendStagedCommandWALIntent: %v", err)
				}
			}
		})

		b.Run(fmt.Sprintf("lanes=%d/parallel", lanes), func(b *testing.B) {
			d := stagedWAL7449OpenDB(b, b.TempDir(), lanes, ProfileCommandWALRelaxed)
			defer func() { _ = d.Close() }()

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				intent := &CommandWALIntent{
					inner: commandWALBatchIntent{
						kind:                  commitlog.CommandKindRawKVBatch,
						scope:                 commitlog.CommandScopeRawKV,
						payloadFormat:         commitlog.PayloadFormatRawKVBatchV1,
						payload:               payload,
						trustedPayload:        true,
						trustedNoExternalRIDs: true,
					},
				}
				for pb.Next() {
					intent.inner.lsn = 0
					intent.inner.staged = false
					intent.inner.coveredRange[0] = CommandWALLSNRange{}
					guard, err := d.LockCommandWALStagingGuardV1()
					if err != nil {
						b.Fatalf("LockCommandWALStagingGuardV1: %v", err)
					}
					if _, err := guard.Append(intent, false); err != nil {
						guard.Release()
						b.Fatalf("guard.Append: %v", err)
					}
					guard.Release()
				}
			})
		})
	}
}
