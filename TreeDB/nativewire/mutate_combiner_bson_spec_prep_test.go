package nativewire

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openBSONSpecPrepNativewireServer(tb testing.TB, docCount int) (*Server, *collections.Collection, [][]byte, func()) {
	tb.Helper()
	opts := backenddb.Options{
		Dir:                    tb.TempDir(),
		ResolvedProfile:        backenddb.ProfileCommandWALRelaxed,
		CommandWAL:             true,
		Durability:             backenddb.DurabilityWALOnRelaxed,
		DisableBackgroundPrune: true,
	}
	db, err := backenddb.Open(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	srv := NewServer(ServerOptions{Backend: db, Collections: mgr})
	colName := "app.spec_prep"
	meta := &collections.CollectionMeta{
		Name: colName,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}
	if _, err := srv.collections.CreateCollection(meta); err != nil {
		_ = srv.Close()
		_ = db.Close()
		tb.Fatalf("create collection: %v", err)
	}
	col, err := srv.collections.OpenCollection(colName)
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		tb.Fatalf("open collection: %v", err)
	}

	ids := make([][]byte, docCount)
	docs := make([][]byte, docCount)
	for i := 0; i < docCount; i++ {
		id := fmt.Sprintf("doc-%05d", i)
		ids[i] = []byte(id)
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: id},
			{Key: "f0", Value: int64(0)},
			{Key: "f1", Value: "init-00000000"},
			{Key: "f2", Value: int64(0)},
			{Key: "f3", Value: "tag-0000"},
		})
		if err != nil {
			_ = srv.Close()
			_ = db.Close()
			tb.Fatalf("marshal %d: %v", i, err)
		}
		docs[i] = raw
	}
	if _, err := col.InsertBatchValidatedBSON(ids, docs); err != nil {
		_ = srv.Close()
		_ = db.Close()
		tb.Fatalf("insert: %v", err)
	}
	return srv, col, ids, func() {
		_ = srv.Close()
		_ = db.Close()
	}
}

func TestNativewireMutateCombinerBSONSetSpecPrepValidationAndConcurrency(t *testing.T) {
	t.Parallel()

	for _, workers := range []int{1, 4, 16, 32} {
		workers := workers
		t.Run(fmt.Sprintf("w%d", workers), func(t *testing.T) {
			t.Parallel()
			const docsPerWorker = 4
			srv, col, ids, cleanup := openBSONSpecPrepNativewireServer(t, workers*docsPerWorker)
			defer cleanup()

			var combiner nativewireMutateCombiner
			var wg sync.WaitGroup
			errCh := make(chan error, workers)
			for w := 0; w < workers; w++ {
				w := w
				wg.Add(1)
				go func() {
					defer wg.Done()
					base := w * docsPerWorker
					for round := 1; round <= 4; round++ {
						for j := 0; j < docsPerWorker; j++ {
							idx := base + j
							mut := collections.DocumentMutation{
								Ops: []collections.FieldMutation{
									{Op: collections.FieldOpSet, Path: "f0", Value: collections.FieldInt64(int64(idx*100 + round))},
									{Op: collections.FieldOpSet, Path: "f1", Value: collections.FieldString(fmt.Sprintf("val-%02d-%04d", round, idx))},
									{Op: collections.FieldOpSet, Path: "f2", Value: collections.FieldInt64(int64(round))},
									{Op: collections.FieldOpSet, Path: "f3", Value: collections.FieldString(fmt.Sprintf("w%02d-r%02d", w, round))},
								},
							}
							srv.inFlight.Add(1)
							res, combined := combiner.run(srv, mutateCombineRequest{
								collectionName: "app.spec_prep",
								collection:     col,
								docID:          ids[idx],
								mutation:       mut,
								ack:            iwire.AckVisible,
							})
							srv.inFlight.Add(-1)
							if !combined {
								var err error
								res.res, err = col.MutateDocument(ids[idx], mut, collections.MutateOptions{})
								res.err = err
							}
							if res.err != nil {
								errCh <- fmt.Errorf("w=%d idx=%d round=%d: %w", w, idx, round, res.err)
								return
							}
							if res.res.MatchedCount != 1 || res.res.ModifiedCount != 1 {
								errCh <- fmt.Errorf("w=%d idx=%d round=%d: matched=%d modified=%d", w, idx, round, res.res.MatchedCount, res.res.ModifiedCount)
								return
							}
						}
					}
				}()
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatal(err)
			}

			for i := 0; i < workers*docsPerWorker; i++ {
				raw, err := col.Get(ids[i])
				if err != nil {
					t.Fatalf("get %d: %v", i, err)
				}
				var got struct {
					F0 int64 `bson:"f0"`
					F2 int64 `bson:"f2"`
				}
				if err := bson.Unmarshal(raw, &got); err != nil {
					t.Fatalf("unmarshal %d: %v", i, err)
				}
				if got.F0 != int64(i*100+4) || got.F2 != 4 {
					t.Fatalf("doc %d f0=%d f2=%d want f0=%d f2=4", i, got.F0, got.F2, i*100+4)
				}
			}
		})
	}
}

func TestNativewireMutateCombinerBSONSetSpecPrepInvalidIsolation(t *testing.T) {
	t.Parallel()

	srv, col, ids, cleanup := openBSONSpecPrepNativewireServer(t, 8)
	defer cleanup()

	badMuts := []struct {
		name string
		mut  collections.DocumentMutation
	}{
		{
			name: "modify_id",
			mut: collections.DocumentMutation{
				Ops: []collections.FieldMutation{{Op: collections.FieldOpSet, Path: "_id", Value: collections.FieldInt64(1)}},
			},
		},
		{
			name: "dollar_field",
			mut: collections.DocumentMutation{
				Ops: []collections.FieldMutation{{Op: collections.FieldOpSet, Path: "$bad", Value: collections.FieldInt64(1)}},
			},
		},
		{
			name: "malformed_raw_bson",
			mut: collections.DocumentMutation{
				Ops: []collections.FieldMutation{{Op: collections.FieldOpSet, Path: "f1", Value: collections.FieldValue{
					Kind:     collections.FieldValueRawBSON,
					BSONType: byte(bson.TypeString),
					Bytes:    []byte{0x09, 0x00, 0x00, 0x00, 'x'},
				}}},
			},
		},
		{
			name: "empty_path",
			mut: collections.DocumentMutation{
				Ops: []collections.FieldMutation{{Op: collections.FieldOpSet, Path: "", Value: collections.FieldInt64(1)}},
			},
		},
	}

	for idx, tc := range badMuts {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			goodItem := acquireMutateCombineItem(mutateCombineRequest{
				collectionName: "app.spec_prep",
				collection:     col,
				docID:          ids[idx],
				mutation: collections.DocumentMutation{
					Ops: []collections.FieldMutation{{Op: collections.FieldOpSet, Path: "f0", Value: collections.FieldInt64(777)}},
				},
				ack: iwire.AckVisible,
			})
			defer releaseMutateCombineItem(goodItem)
			goodItem.prepareBSONSet()
			if !goodItem.bsonSetOK || !goodItem.bsonSetSpec.Prepared() {
				t.Fatalf("expected valid item to prepare cleanly")
			}

			badItem := acquireMutateCombineItem(mutateCombineRequest{
				collectionName: "app.spec_prep",
				collection:     col,
				docID:          ids[idx+4],
				mutation:       tc.mut,
				ack:            iwire.AckVisible,
			})
			defer releaseMutateCombineItem(badItem)
			badItem.prepareBSONSet()
			if badItem.bsonSetOK {
				t.Fatalf("expected invalid mutation %s not to mark bsonSetOK", tc.name)
			}

			applyMutateCombineWaveKnownSingleCollection(srv, []*mutateCombineItem{goodItem, badItem}, true)
			goodRes := <-goodItem.done
			badRes := <-badItem.done
			if goodRes.err != nil || goodRes.res.ModifiedCount != 1 {
				t.Fatalf("good item poisoned by invalid neighbor: res=%+v err=%v", goodRes.res, goodRes.err)
			}
			if badRes.err == nil {
				t.Fatalf("expected error for invalid mutation %s", tc.name)
			}
		})
	}
}

func BenchmarkNativewireMutateCombinerBSONSetW16(b *testing.B) {
	const (
		workers       = 16
		docsPerWorker = 16
	)
	srv, col, ids, cleanup := openBSONSpecPrepNativewireServer(b, workers*docsPerWorker)
	defer cleanup()

	var combiner nativewireMutateCombiner
	mutA := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Op: collections.FieldOpSet, Path: "f0", Value: collections.FieldInt64(111)},
			{Op: collections.FieldOpSet, Path: "f1", Value: collections.FieldString("aaaa-00000001")},
			{Op: collections.FieldOpSet, Path: "f2", Value: collections.FieldInt64(222)},
			{Op: collections.FieldOpSet, Path: "f3", Value: collections.FieldString("tag-aaaa")},
		},
	}
	mutB := collections.DocumentMutation{
		Ops: []collections.FieldMutation{
			{Op: collections.FieldOpSet, Path: "f0", Value: collections.FieldInt64(333)},
			{Op: collections.FieldOpSet, Path: "f1", Value: collections.FieldString("bbbb-00000002")},
			{Op: collections.FieldOpSet, Path: "f2", Value: collections.FieldInt64(444)},
			{Op: collections.FieldOpSet, Path: "f3", Value: collections.FieldString("tag-bbbb")},
		},
	}

	var next atomic.Int64
	var firstErr atomic.Pointer[error]
	b.ReportAllocs()
	b.ResetTimer()
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		w := w
		go func() {
			defer wg.Done()
			base := w * docsPerWorker
			for {
				n := int(next.Add(1) - 1)
				if n >= b.N {
					return
				}
				docID := ids[base+(n%docsPerWorker)]
				mut := mutA
				if (n/docsPerWorker)&1 == 1 {
					mut = mutB
				}
				srv.inFlight.Add(1)
				res, combined := combiner.run(srv, mutateCombineRequest{
					collectionName: "app.spec_prep",
					collection:     col,
					docID:          docID,
					mutation:       mut,
					ack:            iwire.AckVisible,
				})
				srv.inFlight.Add(-1)
				if !combined {
					var err error
					res.res, err = col.MutateDocument(docID, mut, collections.MutateOptions{})
					res.err = err
				}
				if res.err != nil {
					errCopy := res.err
					firstErr.CompareAndSwap(nil, &errCopy)
					return
				}
			}
		}()
	}
	wg.Wait()
	b.StopTimer()
	if errPtr := firstErr.Load(); errPtr != nil {
		b.Fatal(*errPtr)
	}
}
