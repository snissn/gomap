package db

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/snissn/gomap/TreeDB/page"
)

func TestVacuumIndexOnlinePristine(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on Windows")
	}
	for _, layout := range []string{"DATA", "PRIMARY"} {
		t.Run(layout, func(t *testing.T) {
			opts := Options{Dir: t.TempDir(), ResolvedProfile: ProfileNoWALFast, IndexPrimaryDirectory: layout == "PRIMARY", Durability: DurabilityWALOffRelaxed, DisableBackgroundPrune: true}
			db, err := Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if db != nil {
					_ = db.Close()
				}
			}()
			initial := db.idx.Load()
			// Replacement setup removes this file even if the rebuild fails.
			sentinel := filepath.Join(opts.Dir, indexNewFileName)
			if err := os.WriteFile(sentinel, []byte("untouched"), 0600); err != nil {
				t.Fatal(err)
			}
			var last uint64
			for i := 0; i < 3; i++ {
				if i > 0 {
					if err := db.Checkpoint(); err != nil {
						t.Fatal(err)
					}
				}
				stats, err := db.VacuumIndexOnlineWithStats(context.Background())
				if err != nil {
					t.Fatalf("vacuum after %d checkpoints: %v", i, err)
				}
				if stats.AttemptID <= last || stats.Phase != "pristine" || stats.WorkCompleted || stats.ReplacementPagerPages != 0 || stats.RecoverableSetCaptures != 1 || stats != db.VacuumOnlineStats() {
					t.Fatalf("unexpected pristine attempt: %+v", stats)
				}
				last = stats.AttemptID
				if db.idx.Load() != initial || db.State().CommitSeq != 1 || db.durableRoot.slotCommit != [2]uint64{1, 0} {
					t.Fatal("pristine vacuum changed the index or publication frontier")
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if err := db.VacuumIndexOnline(ctx); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled vacuum: %v", err)
			}
			if data, err := os.ReadFile(sentinel); err != nil || string(data) != "untouched" {
				t.Fatalf("vacuum touched replacement file: %q, %v", data, err)
			}
			if err := os.Remove(sentinel); err != nil {
				t.Fatal(err)
			}

			key, value := []byte("key"), []byte("value")
			if err := db.SetSync(key, value); err != nil {
				t.Fatal(err)
			}
			requireReplacement := func() {
				t.Helper()
				before := db.idx.Load()
				stats, err := db.VacuumIndexOnlineWithStats(context.Background())
				if err != nil || !stats.WorkCompleted || stats.ReplacementPagerPages == 0 || db.idx.Load() == before {
					t.Fatalf("expected index replacement: %+v, %v", stats, err)
				}
			}
			requireReplacement()
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := db.Get(key); err != nil || !bytes.Equal(got, value) {
				t.Fatalf("reopened value = %q, %v", got, err)
			}
			if err := db.DeleteSync(key); err != nil {
				t.Fatal(err)
			}
			requireReplacement()
		})
	}
}

func TestVacuumIndexOnlinePristineRejectsRecoveredFallback(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on Windows")
	}
	opts := Options{Dir: t.TempDir(), DisableBackgroundPrune: true}
	db, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetSync([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	slot := db.durableRoot.slot
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Lose the second publication. Recovery can now look identical to initialization.
	f, err := os.OpenFile(filepath.Join(opts.Dir, indexFileName), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.WriteAt(make([]byte, page.PageSize), int64(slot)*page.PageSize)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		t.Fatal(err)
	}
	db, err = Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.State().CommitSeq != 1 || db.durableRoot.slotCommit != [2]uint64{1, 0} {
		t.Fatalf("unexpected recovered slots: %v", db.durableRoot.slotCommit)
	}
	requireTwoSlotFailure(t, db.VacuumIndexOnline(context.Background()))
}

func requireTwoSlotFailure(t *testing.T, err error) {
	t.Helper()
	if err == nil || err.Error() != "vacuum: replacement requires two recoverable durable slots" {
		t.Fatalf("expected two-slot replacement error, got %v", err)
	}
}

func TestVacuumIndexOnlinePristineCompactStorageRequiresReplacement(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on Windows")
	}
	db, err := Open(Options{Dir: t.TempDir(), ResolvedProfile: ProfileNoWALFast, IndexPrimaryDirectory: true, Durability: DurabilityWALOffRelaxed, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	requireTwoSlotFailure(t, db.compactStorageVacuumIndexOnline(context.Background(), true))
}
