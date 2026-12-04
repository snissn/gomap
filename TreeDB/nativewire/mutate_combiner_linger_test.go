package nativewire

import (
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

func openLingerTestBackend(t *testing.T, opts backenddb.Options) *backenddb.DB {
	t.Helper()
	opts.Dir = t.TempDir()
	opts.DisableBackgroundPrune = true
	db, err := backenddb.Open(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestMutateCombinerAdaptiveLingerDurabilityGate(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		opts       backenddb.Options
		ack        iwire.AckPolicy
		wantLinger bool
	}{
		{
			name: "command_wal_relaxed_ack_visible_never_lingers",
			opts: backenddb.Options{
				ResolvedProfile: backenddb.ProfileCommandWALRelaxed,
				CommandWAL:      true,
				Durability:      backenddb.DurabilityWALOnRelaxed,
			},
			ack:        iwire.AckVisible,
			wantLinger: false,
		},
		{
			name: "no_wal_fast_ack_visible_never_lingers",
			opts: backenddb.Options{
				ResolvedProfile: backenddb.ProfileNoWALFast,
				CommandWAL:      false,
				Durability:      backenddb.DurabilityWALOffRelaxed,
			},
			ack:        iwire.AckVisible,
			wantLinger: false,
		},
		{
			name: "no_wal_fast_ack_flushed_never_lingers",
			opts: backenddb.Options{
				ResolvedProfile: backenddb.ProfileNoWALFast,
				CommandWAL:      false,
				Durability:      backenddb.DurabilityWALOffRelaxed,
			},
			ack:        iwire.AckFlushed,
			wantLinger: false,
		},
		{
			name: "no_wal_fast_ack_synced_lingers",
			opts: backenddb.Options{
				ResolvedProfile: backenddb.ProfileNoWALFast,
				CommandWAL:      false,
				Durability:      backenddb.DurabilityWALOffRelaxed,
			},
			ack:        iwire.AckSynced,
			wantLinger: true,
		},
		{
			name: "command_wal_relaxed_ack_synced_lingers",
			opts: backenddb.Options{
				ResolvedProfile: backenddb.ProfileCommandWALRelaxed,
				CommandWAL:      true,
				Durability:      backenddb.DurabilityWALOnRelaxed,
			},
			ack:        iwire.AckSynced,
			wantLinger: true,
		},
		{
			name: "command_wal_durable_ack_visible_lingers",
			opts: backenddb.Options{
				ResolvedProfile: backenddb.ProfileCommandWALDurable,
				CommandWAL:      true,
				Durability:      backenddb.DurabilityDurable,
			},
			ack:        iwire.AckVisible,
			wantLinger: true,
		},
		{
			name: "default_durable_backend_ack_visible_lingers",
			opts: backenddb.Options{
				Durability: backenddb.DurabilityDurable,
			},
			ack:        iwire.AckVisible,
			wantLinger: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := openLingerTestBackend(t, tc.opts)
			srv := NewServer(ServerOptions{Backend: db})

			if got := mutateCombineUsesDurableSync(srv, tc.ack); got != tc.wantLinger {
				t.Fatalf("mutateCombineUsesDurableSync()=%v want %v", got, tc.wantLinger)
			}

			var combiner nativewireMutateCombiner
			key := mutateCombineLaneKey{server: srv, collectionName: "bench.docs"}
			now := time.Now()
			// Seed sustained slow-wave multi-writer history (>= 2 consecutive slow waves).
			combiner.mu.Lock()
			combiner.recordWaveLocked(key, 4, 4*time.Millisecond, now.Add(-2*time.Millisecond))
			combiner.recordWaveLocked(key, 4, 4*time.Millisecond, now)
			combiner.mu.Unlock()

			lane := acquireMutateCombineLane()
			defer releaseMutateCombineLane(lane)
			item := acquireMutateCombineItem(mutateCombineRequest{
				collectionName: "bench.docs",
				docID:          []byte("doc-1"),
				ack:            tc.ack,
			})
			defer releaseMutateCombineItem(item)
			lane.queue = append(lane.queue, item)

			gotLinger := combiner.waitForCoalesceWindow(srv, key, lane, false)
			if gotLinger != tc.wantLinger {
				t.Fatalf("waitForCoalesceWindow()=%v want %v", gotLinger, tc.wantLinger)
			}
			gotCounter := srv.counters.snapshot()["mutate_combiner.linger_total"]
			var wantCounter uint64
			if tc.wantLinger {
				wantCounter = 1
			}
			if gotCounter != wantCounter {
				t.Fatalf("mutate_combiner.linger_total=%d want %d", gotCounter, wantCounter)
			}
		})
	}
}
