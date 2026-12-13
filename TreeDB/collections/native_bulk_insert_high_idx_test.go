package collections

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func buildHighIdxDefinitions(numIndexes int, includeUnique bool) []IndexDefinition {
	defs := make([]IndexDefinition, 0, numIndexes)
	for i := 0; i < numIndexes; i++ {
		if i == 0 && includeUnique {
			defs = append(defs, IndexDefinition{
				Name:      "u0_1",
				Field:     "u0",
				ValueType: IndexValueString,
				Unique:    true,
			})
			continue
		}
		if i%2 == 0 {
			defs = append(defs, IndexDefinition{
				Name:      fmt.Sprintf("k%02d_1", i),
				Field:     fmt.Sprintf("k%02d", i),
				ValueType: IndexValueInt64,
			})
		} else {
			defs = append(defs, IndexDefinition{
				Name:      fmt.Sprintf("s%02d_1", i),
				Field:     fmt.Sprintf("s%02d", i),
				ValueType: IndexValueString,
			})
		}
	}
	return defs
}

func buildHighIdxBSONBatch(tb testing.TB, producer, wave, count, numIndexes int, includeUnique bool) ([][]byte, [][]byte) {
	tb.Helper()
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	base := int64(producer*1_000_000 + wave*10_000)
	for i := 0; i < count; i++ {
		seq := base + int64(i)
		id := fmt.Sprintf("p%02d-w%04d-%06d", producer, wave, i)
		ids[i] = []byte(id)
		d := make(bson.D, 0, numIndexes+2)
		d = append(d, bson.E{Key: "_id", Value: id})
		for idx := 0; idx < numIndexes; idx++ {
			if idx == 0 && includeUnique {
				d = append(d, bson.E{Key: "u0", Value: fmt.Sprintf("uniq-%02d-%04d-%06d", producer, wave, i)})
				continue
			}
			if idx%2 == 0 {
				d = append(d, bson.E{Key: fmt.Sprintf("k%02d", idx), Value: seq*int64(idx+1) + int64(idx)})
			} else {
				d = append(d, bson.E{Key: fmt.Sprintf("s%02d", idx), Value: fmt.Sprintf("v%02d-%02d-%04d-%06d", idx, producer, wave, i)})
			}
		}
		raw, err := bson.Marshal(d)
		if err != nil {
			tb.Fatalf("marshal bson doc: %v", err)
		}
		docs[i] = raw
	}
	return ids, docs
}

func TestNativeBulkInsertConcurrent8Producers16SecondaryIndexes(t *testing.T) {
	const (
		producers  = 8
		waves      = 3
		batchSize  = 200
		numIndexes = 16
	)
	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "fast", profile: treedb.ProfileNoWALFast},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
		{name: "durable", profile: treedb.ProfileCommandWALDurable},
	}

	for _, tc := range profiles {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := treedb.OptionsForSemantic(tc.profile, dir)
			opts.BackgroundCheckpointInterval = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("open %s treedb: %v", tc.name, err)
			}
			ownerClosed := false
			t.Cleanup(func() {
				if !ownerClosed {
					_ = owner.Close()
				}
			})
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("native semantic backend: %v", err)
			}
			manager := NewCollectionManager(backend)
			managerClosed := false
			t.Cleanup(func() {
				if !managerClosed {
					_ = manager.Close()
				}
			})

			defs := buildHighIdxDefinitions(numIndexes, true)
			meta := &CollectionMeta{
				Name: "high_idx_16",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatBSON,
				},
				Indexes: defs,
			}
			if _, err := manager.CreateCollection(meta); err != nil {
				t.Fatalf("create collection: %v", err)
			}
			col, err := manager.OpenCollection("high_idx_16")
			if err != nil {
				t.Fatalf("open collection: %v", err)
			}

			batchIDs := make([][][][]byte, producers)
			batchDocs := make([][][][]byte, producers)
			for p := 0; p < producers; p++ {
				batchIDs[p] = make([][][]byte, waves)
				batchDocs[p] = make([][][]byte, waves)
				for w := 0; w < waves; w++ {
					batchIDs[p][w], batchDocs[p][w] = buildHighIdxBSONBatch(t, p, w, batchSize, numIndexes, true)
				}
			}

			start := make(chan struct{})
			errs := make([]error, producers)
			var wg sync.WaitGroup
			for p := 0; p < producers; p++ {
				wg.Add(1)
				go func(pid int) {
					defer wg.Done()
					<-start
					for w := 0; w < waves; w++ {
						if err := col.InsertBatchValidatedBSONNoResultIDs(batchIDs[pid][w], batchDocs[pid][w]); err != nil {
							errs[pid] = err
							return
						}
					}
				}(p)
			}
			close(start)
			wg.Wait()
			for p, err := range errs {
				if err != nil {
					t.Fatalf("producer %d failed: %v", p, err)
				}
			}

			// Verify unique index constraint rejects duplicate u0 value in a bulk batch.
			dupIDs, dupDocs := buildHighIdxBSONBatch(t, 99, 0, 4, numIndexes, true)
			// Overwrite doc 2 with an existing u0 from producer 0, wave 0, item 0.
			var dupDoc bson.D
			if err := bson.Unmarshal(dupDocs[2], &dupDoc); err != nil {
				t.Fatalf("unmarshal dup doc: %v", err)
			}
			for i := range dupDoc {
				if dupDoc[i].Key == "u0" {
					dupDoc[i].Value = "uniq-00-0000-000000"
					break
				}
			}
			dupDocs[2], err = bson.Marshal(dupDoc)
			if err != nil {
				t.Fatalf("marshal dup doc: %v", err)
			}
			dupErr := col.InsertBatchValidatedBSONNoResultIDs(dupIDs, dupDocs)
			if !errors.Is(dupErr, ErrUniqueIndexConflict) {
				t.Fatalf("expected ErrUniqueIndexConflict for duplicate u0, got %v", dupErr)
			}

			verifyIndexes := func(label string, target *Collection) {
				t.Helper()
				// Verify sample documents from each producer/wave across all 16 indexes.
				for _, p := range []int{0, 3, 7} {
					for _, w := range []int{0, waves - 1} {
						i := batchSize / 2
						wantID := batchIDs[p][w][i]
						gotDoc, err := target.Get(wantID)
						if err != nil || !bytes.Equal(gotDoc, batchDocs[p][w][i]) {
							t.Fatalf("%s Get(p=%d w=%d i=%d) mismatch: err=%v", label, p, w, i, err)
						}
						seq := int64(p*1_000_000 + w*10_000 + i)
						for idx := 0; idx < numIndexes; idx++ {
							var val any
							if idx == 0 {
								val = fmt.Sprintf("uniq-%02d-%04d-%06d", p, w, i)
							} else if idx%2 == 0 {
								val = seq*int64(idx+1) + int64(idx)
							} else {
								val = fmt.Sprintf("v%02d-%02d-%04d-%06d", idx, p, w, i)
							}
							gotIDs, err := target.FindByIndexValue(defs[idx].Name, val)
							if err != nil {
								t.Fatalf("%s FindByIndex(%s, %v) err: %v", label, defs[idx].Name, val, err)
							}
							found := false
							for _, gid := range gotIDs {
								if bytes.Equal(gid, wantID) {
									found = true
									break
								}
							}
							if !found {
								t.Fatalf("%s FindByIndex(%s, %v) missing %q (got %d ids)", label, defs[idx].Name, val, wantID, len(gotIDs))
							}
						}
					}
				}
			}

			verifyIndexes("live", col)

			if err := owner.Checkpoint(); err != nil {
				t.Fatalf("checkpoint: %v", err)
			}
			verifyIndexes("post-checkpoint", col)

			managerClosed = true
			if err := manager.Close(); err != nil {
				t.Fatalf("close manager: %v", err)
			}
			ownerClosed = true
			if err := owner.Close(); err != nil {
				t.Fatalf("close owner: %v", err)
			}

			reopenOpts := treedb.OptionsForSemantic(tc.profile, dir)
			reopenOpts.BackgroundCheckpointInterval = -1
			reopened, err := treedb.Open(reopenOpts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer func() {
				if err := reopened.Close(); err != nil {
					t.Errorf("close reopened: %v", err)
				}
			}()
			recBackend, err := reopened.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("reopen backend: %v", err)
			}
			recMgr := NewCollectionManager(recBackend)
			defer func() {
				if err := recMgr.Close(); err != nil {
					t.Errorf("close reopened manager: %v", err)
				}
			}()
			recCol, err := recMgr.OpenCollection("high_idx_16")
			if err != nil {
				t.Fatalf("reopen collection: %v", err)
			}
			verifyIndexes("reopened", recCol)
		})
	}
}

func BenchmarkNativeBulkInsert8ProducersHighIdx(b *testing.B) {
	const (
		producers = 8
		batchSize = 2500
		waves     = 10 // 8 * 10 * 2500 = 200,000 docs per iteration
	)
	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "fast", profile: treedb.ProfileNoWALFast},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
		{name: "durable", profile: treedb.ProfileCommandWALDurable},
	}
	idxCounts := []int{0, 8, 16, 32}

	for _, prof := range profiles {
		for _, numIndexes := range idxCounts {
			name := fmt.Sprintf("%s/idx=%d", prof.name, numIndexes)
			b.Run(name, func(b *testing.B) {
				defs := buildHighIdxDefinitions(numIndexes, false)
				batchIDs := make([][][][]byte, producers)
				batchDocs := make([][][][]byte, producers)
				for p := 0; p < producers; p++ {
					batchIDs[p] = make([][][]byte, waves)
					batchDocs[p] = make([][][]byte, waves)
					for w := 0; w < waves; w++ {
						batchIDs[p][w], batchDocs[p][w] = buildHighIdxBSONBatch(b, p, w, batchSize, numIndexes, false)
					}
				}
				totalDocs := float64(producers * waves * batchSize)
				var replyDur, settledDur time.Duration

				b.ResetTimer()
				for iter := 0; iter < b.N; iter++ {
					b.StopTimer()
					dir := b.TempDir()
					opts := treedb.OptionsForSemantic(prof.profile, dir)
					owner, err := treedb.Open(opts)
					if err != nil {
						b.Fatalf("open: %v", err)
					}
					backend, err := owner.NativeSemanticBackend()
					if err != nil {
						_ = owner.Close()
						b.Fatalf("backend: %v", err)
					}
					mgr := NewCollectionManager(backend)
					meta := &CollectionMeta{
						Name:    "bench_high_idx",
						Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
						Indexes: defs,
					}
					if _, err := mgr.CreateCollection(meta); err != nil {
						_ = mgr.Close()
						_ = owner.Close()
						b.Fatalf("create: %v", err)
					}
					col, err := mgr.OpenCollection("bench_high_idx")
					if err != nil {
						_ = mgr.Close()
						_ = owner.Close()
						b.Fatalf("open col: %v", err)
					}
					b.StartTimer()

					t0 := time.Now()
					start := make(chan struct{})
					errs := make([]error, producers)
					var wg sync.WaitGroup
					for p := 0; p < producers; p++ {
						wg.Add(1)
						go func(pid int) {
							defer wg.Done()
							<-start
							for w := 0; w < waves; w++ {
								if err := col.InsertBatchValidatedBSONNoResultIDs(batchIDs[pid][w], batchDocs[pid][w]); err != nil {
									errs[pid] = err
									return
								}
							}
						}(p)
					}
					close(start)
					wg.Wait()
					replyElapsed := time.Since(t0)
					for p, err := range errs {
						if err != nil {
							b.Fatalf("producer %d failed: %v", p, err)
						}
					}
					if err := owner.Checkpoint(); err != nil {
						b.Fatalf("checkpoint: %v", err)
					}
					settledElapsed := time.Since(t0)
					replyDur += replyElapsed
					settledDur += settledElapsed

					b.StopTimer()
					_ = mgr.Close()
					_ = owner.Close()
				}
				if replyDur > 0 {
					b.ReportMetric((totalDocs*float64(b.N))/replyDur.Seconds(), "reply_docs/s")
				}
				if settledDur > 0 {
					b.ReportMetric((totalDocs*float64(b.N))/settledDur.Seconds(), "settled_docs/s")
				}
			})
		}
	}
}
