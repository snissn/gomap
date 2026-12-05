package treedb_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

func TestPublicMultiLaneCommandWAL_AllProfilesAndLanes(t *testing.T) {
	profiles := []struct {
		name       string
		profile    treedb.Profile
		wantCmdWAL string
		syncWrites bool
	}{
		{
			name:       "durable",
			profile:    treedb.ProfileCommandWALDurable,
			wantCmdWAL: "true",
			syncWrites: true,
		},
		{
			name:       "relaxed",
			profile:    treedb.ProfileCommandWALRelaxed,
			wantCmdWAL: "true",
			syncWrites: false,
		},
		{
			name:       "wal_off",
			profile:    treedb.ProfileNoWALFast,
			wantCmdWAL: "false",
			syncWrites: false,
		},
	}

	assertProfileStats := func(t *testing.T, db *treedb.DB, wantProfile treedb.Profile, wantCmdWAL string, lanes int) {
		t.Helper()
		stats := db.Stats()
		if stats == nil {
			t.Fatalf("db.Stats() returned nil")
		}
		if got := stats["treedb.profile.resolved"]; got != string(wantProfile) {
			t.Fatalf("treedb.profile.resolved=%q want %q", got, string(wantProfile))
		}
		if got := stats["treedb.command_wal.enabled"]; got != wantCmdWAL {
			t.Fatalf("treedb.command_wal.enabled=%q want %q", got, wantCmdWAL)
		}
		if wantCmdWAL == "true" {
			wantLanes := fmt.Sprintf("%d", lanes)
			if got := stats["treedb.command_wal.lanes"]; got != wantLanes {
				t.Fatalf("treedb.command_wal.lanes=%q want %q", got, wantLanes)
			}
		}
	}

	// Build deterministic payloads straddling the 32 KiB multi-lane fan-out threshold.
	const fanoutPayloadBytes = 36 << 10
	valueFor := func(workerID, i int) []byte {
		base := []byte(fmt.Sprintf("pub-v-%02d-%04d-payload-", workerID, i))
		if i%4 != 0 {
			return base
		}
		out := make([]byte, fanoutPayloadBytes)
		for off := 0; off < len(out); off += len(base) {
			copy(out[off:], base)
		}
		return out
	}

	for _, p := range profiles {
		for _, lanes := range []int{1, 4, 8} {
			t.Run(fmt.Sprintf("%s/lanes=%d", p.name, lanes), func(t *testing.T) {
				dir := t.TempDir()
				opts := treedb.OptionsFor(p.profile, dir)
				opts.JournalLanes = lanes
				opts.CommandWALSegmentTargetBytes = 1 << 20
				db, err := treedb.Open(opts)
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				assertProfileStats(t, db, p.profile, p.wantCmdWAL, lanes)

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
							v := valueFor(workerID, i)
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

				if p.wantCmdWAL == "true" && lanes > 1 {
					nonEmptyLanes := countNonEmptyPublicCommandWALLanes(t, filepath.Join(dir, "wal"))
					if nonEmptyLanes < 2 {
						_ = db.Close()
						t.Fatalf("expected >1 non-empty command WAL lanes on 36 KiB fan-out payloads (lanes=%d), got %d", lanes, nonEmptyLanes)
					}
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
				assertProfileStats(t, reopened, p.profile, p.wantCmdWAL, lanes)

				for w := 0; w < workers; w++ {
					for i := 0; i < keysPerWorker; i++ {
						k := []byte(fmt.Sprintf("pub-k-%02d-%04d", w, i))
						want := valueFor(w, i)
						got, err := reopened.Get(k)
						if err != nil {
							t.Fatalf("Get(%s): %v", k, err)
						}
						if !bytes.Equal(got, want) {
							t.Fatalf("Get(%s) len=%d want len=%d", k, len(got), len(want))
						}
					}
				}
			})
		}
	}
}

func countNonEmptyPublicCommandWALLanes(t *testing.T, walDir string) int {
	t.Helper()
	entries, err := os.ReadDir(walDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", walDir, err)
	}
	lanes := make(map[string]struct{})
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "commit-l") || !strings.HasSuffix(name, ".log") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			t.Fatalf("Stat(%s): %v", name, err)
		}
		if info.Size() <= 0 {
			continue
		}
		rest := strings.TrimPrefix(name, "commit-l")
		dash := strings.IndexByte(rest, '-')
		if dash > 0 {
			lanes[rest[:dash]] = struct{}{}
		}
	}
	return len(lanes)
}
