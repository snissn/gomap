package treedb_test

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

func TestPublicMultiLaneCommandWAL_AllProfilesAndLanes(t *testing.T) {
	profiles := []struct {
		name       string
		durability treedb.DurabilityMode
		syncWrites bool
	}{
		{
			name:       "durable",
			durability: treedb.DurabilityDurable,
			syncWrites: true,
		},
		{
			name:       "relaxed",
			durability: treedb.DurabilityWALOnRelaxed,
			syncWrites: false,
		},
		{
			name:       "wal_off",
			durability: treedb.DurabilityWALOffRelaxed,
			syncWrites: false,
		},
	}

	for _, p := range profiles {
		for _, lanes := range []int{1, 4, 8} {
			t.Run(fmt.Sprintf("%s/lanes=%d", p.name, lanes), func(t *testing.T) {
				dir := t.TempDir()
				opts := treedb.Options{
					Dir:                          dir,
					Durability:                   p.durability,
					JournalLanes:                 lanes,
					CommandWALSegmentTargetBytes: 1 << 20,
				}
				db, err := treedb.Open(opts)
				if err != nil {
					t.Fatalf("Open: %v", err)
				}

				const workers = 4
				const keysPerWorker = 20
				var wg sync.WaitGroup
				errCh := make(chan error, workers)
				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func(workerID int) {
						defer wg.Done()
						for i := 0; i < keysPerWorker; i++ {
							k := []byte(fmt.Sprintf("pub-k-%02d-%04d", workerID, i))
							v := []byte(fmt.Sprintf("pub-v-%02d-%04d-payload", workerID, i))
							if i%2 == 0 {
								if p.syncWrites {
									if err := db.SetSync(k, v); err != nil {
										errCh <- fmt.Errorf("SetSync %s: %w", k, err)
										return
									}
								} else {
									if err := db.Set(k, v); err != nil {
										errCh <- fmt.Errorf("Set %s: %w", k, err)
										return
									}
								}
							} else {
								b := db.NewBatch()
								if err := b.Set(k, v); err != nil {
									_ = b.Close()
									errCh <- fmt.Errorf("Batch.Set %s: %w", k, err)
									return
								}
								var wErr error
								if p.syncWrites {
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
					_ = db.Close()
					t.Fatal(err)
				}

				if err := db.Checkpoint(); err != nil {
					_ = db.Close()
					t.Fatalf("Checkpoint: %v", err)
				}
				if err := db.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}

				reopened, err := treedb.Open(opts)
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
						k := []byte(fmt.Sprintf("pub-k-%02d-%04d", w, i))
						want := []byte(fmt.Sprintf("pub-v-%02d-%04d-payload", w, i))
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
