package collections

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestBackgroundStorageMaintenanceConcurrentCommandWALInsertBatchNoCommitAmbiguous(t *testing.T) {
	for _, usePrepared := range []bool{false, true} {
		name := "insert_batch"
		if usePrepared {
			name = "prepared_insert_batch"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			db, err := backenddb.Open(backenddb.Options{
				Dir:                        dir,
				CommandWAL:                 true,
				ResolvedProfile:            backenddb.ProfileCommandWALDurable,
				Durability:                 backenddb.DurabilityDurable,
				IndexOuterLeavesInValueLog: true,
			})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer func() {
				if db != nil {
					_ = db.Close()
				}
			}()

			mgr := NewCollectionManager(db)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "bg_maint_race",
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("bg_maint_race")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var (
				bgWG      sync.WaitGroup
				bgRuns    atomic.Int64
				bgErrCh   = make(chan error, 1)
				stopMaint = make(chan struct{})
			)
			bgWG.Add(1)
			go func() {
				defer bgWG.Done()
				for {
					select {
					case <-stopMaint:
						return
					default:
					}
					if _, compactErr := mgr.CompactStorage(ctx, CompactStorageOptions{
						Mode: backenddb.CompactStorageDefault,
					}); compactErr != nil {
						if errors.Is(compactErr, context.Canceled) || isBenignCollectionAutoMaintainError(compactErr) {
							return
						}
						if errors.Is(compactErr, ErrCommitAmbiguous) ||
							errors.Is(compactErr, backenddb.ErrRecoveryRequired) ||
							strings.Contains(compactErr.Error(), "durable-root candidate base changed") {
							select {
							case bgErrCh <- compactErr:
							default:
							}
							return
						}
					}
					bgRuns.Add(1)
				}
			}()

			const (
				totalBatches = 24
				batchSize    = 32
			)
			payload := strings.Repeat("x", 256)
			for batchIdx := 0; batchIdx < totalBatches; batchIdx++ {
				ids := make([][]byte, batchSize)
				docs := make([][]byte, batchSize)
				for i := 0; i < batchSize; i++ {
					id := fmt.Sprintf("doc-%06d", batchIdx*batchSize+i)
					ids[i] = []byte(id)
					docs[i] = []byte(fmt.Sprintf(`{"_id":"%s","batch":%d,"seq":%d,"pad":"%s"}`, id, batchIdx, i, payload))
				}
				if !usePrepared {
					if _, err := col.InsertBatch(ids, docs); err != nil {
						close(stopMaint)
						cancel()
						bgWG.Wait()
						t.Fatalf("InsertBatch %d failed: %v", batchIdx, err)
					}
				} else {
					prep, err := col.PrepareInsertBatchOwned(ids, docs, 4<<30)
					if err != nil {
						close(stopMaint)
						cancel()
						bgWG.Wait()
						t.Fatalf("PrepareInsertBatchOwned %d failed: %v", batchIdx, err)
					}
					if _, err := col.CommitPreparedInsertBatch(prep); err != nil {
						prep.Abandon()
						close(stopMaint)
						cancel()
						bgWG.Wait()
						t.Fatalf("CommitPreparedInsertBatch %d failed: %v", batchIdx, err)
					}
				}
			}

			close(stopMaint)
			cancel()
			bgWG.Wait()

			select {
			case bgErr := <-bgErrCh:
				t.Fatalf("background CompactStorage hit fatal error: %v", bgErr)
			default:
			}

			if err := db.Close(); err != nil {
				t.Fatalf("close db: %v", err)
			}
			db = nil

			reopened, err := backenddb.Open(backenddb.Options{
				Dir:                        dir,
				CommandWAL:                 true,
				ResolvedProfile:            backenddb.ProfileCommandWALDurable,
				Durability:                 backenddb.DurabilityDurable,
				IndexOuterLeavesInValueLog: true,
			})
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			defer func() { _ = reopened.Close() }()

			reopenedMgr := NewCollectionManager(reopened)
			reopenedCol, err := reopenedMgr.OpenCollection("bg_maint_race")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}
			for _, checkID := range []int{0, batchSize - 1, (totalBatches/2)*batchSize + 7, totalBatches*batchSize - 1} {
				id := fmt.Sprintf("doc-%06d", checkID)
				doc, err := reopenedCol.Get([]byte(id))
				if err != nil {
					t.Fatalf("Get(%q) after reopen: %v", id, err)
				}
				if !strings.Contains(string(doc), id) {
					t.Fatalf("Get(%q) returned unexpected doc %q", id, string(doc))
				}
			}
			t.Logf("completed %d batches (%d docs) concurrently with %d CompactStorage passes", totalBatches, totalBatches*batchSize, bgRuns.Load())
		})
	}
}
