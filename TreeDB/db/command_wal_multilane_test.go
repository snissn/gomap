package db

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func TestDBMultiLaneCommandWAL_KVAndBatchAllDurabilityModes(t *testing.T) {
	modes := []struct {
		name       string
		durability DurabilityMode
		commandWAL bool
		syncWrites bool
	}{
		{
			name:       "durable_command_wal",
			durability: DurabilityDurable,
			commandWAL: true,
			syncWrites: true,
		},
		{
			name:       "relaxed_command_wal",
			durability: DurabilityWALOnRelaxed,
			commandWAL: true,
			syncWrites: false,
		},
		{
			name:       "wal_off_relaxed",
			durability: DurabilityWALOffRelaxed,
			commandWAL: false,
			syncWrites: false,
		},
	}

	for _, mode := range modes {
		for _, lanes := range []int{1, 4, 8} {
			t.Run(fmt.Sprintf("%s/lanes=%d", mode.name, lanes), func(t *testing.T) {
				dir := t.TempDir()
				opts := Options{
					Dir:                          dir,
					Durability:                   mode.durability,
					CommandWAL:                   mode.commandWAL,
					JournalLanes:                 lanes,
					CommandWALSegmentTargetBytes: 1 << 20,
				}
				database, err := Open(opts)
				if err != nil {
					t.Fatalf("Open: %v", err)
				}

				if mode.commandWAL {
					wantLanes := fmt.Sprintf("%d", lanes)
					if got := database.Stats()["treedb.command_wal.lanes"]; got != wantLanes {
						_ = database.Close()
						t.Fatalf("treedb.command_wal.lanes=%q want %q", got, wantLanes)
					}
				}

				const workers = 4
				const keysPerWorker = 25
				var wg sync.WaitGroup
				errCh := make(chan error, workers)
				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func(workerID int) {
						defer wg.Done()
						for i := 0; i < keysPerWorker; i++ {
							k := []byte(fmt.Sprintf("k-%02d-%04d", workerID, i))
							v := []byte(fmt.Sprintf("v-%02d-%04d-payload", workerID, i))
							if i%2 == 0 {
								if mode.syncWrites {
									if err := database.SetSync(k, v); err != nil {
										errCh <- fmt.Errorf("SetSync %s: %w", k, err)
										return
									}
								} else {
									if err := database.Set(k, v); err != nil {
										errCh <- fmt.Errorf("Set %s: %w", k, err)
										return
									}
								}
							} else {
								b := database.NewBatch()
								if err := b.Set(k, v); err != nil {
									_ = b.Close()
									errCh <- fmt.Errorf("Batch.Set %s: %w", k, err)
									return
								}
								var wErr error
								if mode.syncWrites {
									wErr = b.WriteSync()
								} else {
									wErr = b.Write()
								}
								_ = b.Close()
								if wErr != nil {
									errCh <- fmt.Errorf("Batch.Write %s: %w", k, wErr)
									return
								}
							}
						}
					}(w)
				}
				wg.Wait()
				close(errCh)
				for err := range errCh {
					_ = database.Close()
					t.Fatal(err)
				}

				if mode.commandWAL {
					if err := database.FlushCommandWAL(true); err != nil {
						_ = database.Close()
						t.Fatalf("FlushCommandWAL(true): %v", err)
					}
					if err := database.RotateCommandWALActiveSegment(true); err != nil {
						_ = database.Close()
						t.Fatalf("RotateCommandWALActiveSegment: %v", err)
					}
				}

				if err := database.Checkpoint(); err != nil {
					_ = database.Close()
					t.Fatalf("Checkpoint: %v", err)
				}

				if mode.commandWAL {
					if err := database.CleanupCommandWALCoveredSegments(true); err != nil {
						_ = database.Close()
						t.Fatalf("CleanupCommandWALCoveredSegments: %v", err)
					}
					// Verify every active lane segment still exists after cleanup.
					if database.commandJournalPool != nil {
						for laneIdx, activePath := range database.commandJournalPool.ActivePaths() {
							if _, statErr := os.Stat(activePath); statErr != nil {
								_ = database.Close()
								t.Fatalf("active lane %d segment %s missing after cleanup: %v", laneIdx, filepath.Base(activePath), statErr)
							}
						}
					}
				}

				if err := database.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}

				// Reopen and verify every written key survived cleanly.
				reopened, err := Open(opts)
				if err != nil {
					t.Fatalf("Reopen: %v", err)
				}
				defer func() {
					if err := reopened.Close(); err != nil {
						t.Errorf("reopened.Close: %v", err)
					}
				}()
				for w := 0; w < workers; w++ {
					for i := 0; i < keysPerWorker; i++ {
						k := []byte(fmt.Sprintf("k-%02d-%04d", w, i))
						want := []byte(fmt.Sprintf("v-%02d-%04d-payload", w, i))
						got, err := reopened.Get(k)
						if err != nil {
							t.Fatalf("Get(%s): %v", k, err)
						}
						if !bytes.Equal(got, want) {
							t.Fatalf("Get(%s)=%q want %q", k, got, want)
						}
					}
				}
			})
		}
	}
}

func TestDBMultiLaneCommandWAL_ReopenWithDifferentLaneCount(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                          dir,
		Durability:                   DurabilityDurable,
		CommandWAL:                   true,
		JournalLanes:                 4,
		CommandWALSegmentTargetBytes: 1 << 20,
	}
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(4 lanes): %v", err)
	}
	for i := 0; i < 40; i++ {
		k := []byte(fmt.Sprintf("lane-key-%04d", i))
		v := []byte(fmt.Sprintf("lane-val-%04d", i))
		if err := database.SetSync(k, v); err != nil {
			_ = database.Close()
			t.Fatalf("SetSync(%s): %v", k, err)
		}
	}
	if err := database.Close(); err != nil {
		t.Fatalf("Close(4 lanes): %v", err)
	}

	// Reopen with 1 lane (downgrade) and verify all keys + new writes.
	opts.JournalLanes = 1
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(1 lane): %v", err)
	}
	for i := 0; i < 40; i++ {
		k := []byte(fmt.Sprintf("lane-key-%04d", i))
		want := []byte(fmt.Sprintf("lane-val-%04d", i))
		got, err := reopened.Get(k)
		if err != nil {
			_ = reopened.Close()
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			_ = reopened.Close()
			t.Fatalf("Get(%s)=%q want %q", k, got, want)
		}
	}
	if err := reopened.SetSync([]byte("after-downgrade"), []byte("ok")); err != nil {
		_ = reopened.Close()
		t.Fatalf("SetSync after downgrade: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close(1 lane): %v", err)
	}

	// Reopen with 8 lanes (upgrade) and verify all keys.
	opts.JournalLanes = 8
	upgraded, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(8 lanes): %v", err)
	}
	defer func() { _ = upgraded.Close() }()
	got, err := upgraded.Get([]byte("after-downgrade"))
	if err != nil || string(got) != "ok" {
		t.Fatalf("Get(after-downgrade)=%q err=%v want ok", got, err)
	}
}

func BenchmarkDBMultiLaneCommandWAL_ConcurrentKV(b *testing.B) {
	val := bytes.Repeat([]byte("x"), 256)
	for _, lanes := range []int{1, 4, 8} {
		for _, syncWrites := range []bool{false, true} {
			modeName := "relaxed"
			durability := DurabilityWALOnRelaxed
			if syncWrites {
				modeName = "durable"
				durability = DurabilityDurable
			}
			b.Run(fmt.Sprintf("%s/lanes=%d", modeName, lanes), func(b *testing.B) {
				database, err := Open(Options{
					Dir:                          b.TempDir(),
					Durability:                   durability,
					CommandWAL:                   true,
					JournalLanes:                 lanes,
					CommandWALSegmentTargetBytes: 64 << 20,
				})
				if err != nil {
					b.Fatalf("Open: %v", err)
				}
				b.Cleanup(func() { _ = database.Close() })
				var seq atomic.Uint64
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						id := seq.Add(1)
						k := []byte(fmt.Sprintf("bench-key-%012d", id))
						var err error
						if syncWrites {
							err = database.SetSync(k, val)
						} else {
							err = database.Set(k, val)
						}
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
			})
		}
	}
}
