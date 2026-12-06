package nativewire

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMutateCombinerParallelSameIDContention(t *testing.T) {
	t.Parallel()

	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "command_wal_relaxed", profile: treedb.ProfileCommandWALRelaxed},
		{name: "no_wal_fast", profile: treedb.ProfileNoWALFast},
	}
	formats := []collections.DocumentFormat{
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
		collections.DocumentFormatTemplateV1,
	}

	for _, prof := range profiles {
		prof := prof
		for _, format := range formats {
			format := format
			t.Run(prof.name+"/"+string(format), func(t *testing.T) {
				t.Parallel()
				opts := treedb.OptionsFor(prof.profile, t.TempDir())
				opts.MemtableMode = "cow_btree"
				opts.FlushThreshold = 1 << 30
				opts.BackgroundCheckpointInterval = -1
				opts.BackgroundCheckpointIdleDuration = -1
				owner, err := treedb.Open(opts)
				if err != nil {
					t.Fatalf("treedb.Open: %v", err)
				}
				t.Cleanup(func() { _ = owner.Close() })
				backend, err := owner.NativeSemanticBackend()
				if err != nil {
					t.Fatalf("NativeSemanticBackend: %v", err)
				}
				mgr := collections.NewCollectionManager(backend)

				if _, err := mgr.CreateCollection(&collections.CollectionMeta{
					Name:    "app.hot",
					Options: collections.CollectionOptions{DocumentFormat: format},
					Indexes: []collections.IndexDefinition{
						{Name: "email_1", Field: "email", ValueType: collections.IndexValueString, Unique: true},
						{Name: "city_1", Field: "city", ValueType: collections.IndexValueString},
					},
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("app.hot")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				var seedDoc []byte
				switch format {
				case collections.DocumentFormatBSON:
					seedDoc, err = bson.Marshal(bson.D{
						{Key: "_id", Value: "hot1"},
						{Key: "email", Value: "hot1@example.com"},
						{Key: "city", Value: "NYC"},
						{Key: "count", Value: int64(0)},
					})
				case collections.DocumentFormatTemplateV1:
					seedDoc, err = collections.EncodeTemplateV1DocumentJSON([]byte(`{"_id":"hot1","email":"hot1@example.com","city":"NYC","count":0}`))
				default:
					seedDoc = []byte(`{"_id":"hot1","email":"hot1@example.com","city":"NYC","count":0}`)
				}
				if err != nil {
					t.Fatalf("encode seed: %v", err)
				}
				if _, err := col.Insert([]byte("hot1"), seedDoc); err != nil {
					t.Fatalf("Insert: %v", err)
				}

				srv := NewServer(ServerOptions{
					Backend:     backend,
					Collections: mgr,
				})
				t.Cleanup(func() { _ = srv.Close() })

				const workers = 8
				const opsPerWorker = 20
				ctx := context.Background()

				var wg sync.WaitGroup
				errCh := make(chan error, workers*opsPerWorker)
				for w := 0; w < workers; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						clientConn, serverConn := net.Pipe()
						doneServe := make(chan struct{})
						go func() {
							defer close(doneServe)
							_ = srv.ServeConn(ctx, serverConn)
						}()
						c := NewClient(clientConn)
						defer func() {
							_ = c.Close()
							<-doneServe
						}()
						if err := c.Hello(ctx); err != nil {
							errCh <- err
							return
						}
						for i := 0; i < opsPerWorker; i++ {
							res, err := c.MutateDocument(ctx, CollectionNameRef("app.hot"), []byte("hot1"), collections.DocumentMutation{
								Ops: []collections.FieldMutation{
									{Op: collections.FieldOpInc, Path: "count", Value: collections.FieldInt64(1)},
								},
							}, collections.MutateOptions{})
							if err != nil {
								errCh <- err
								return
							}
							if res.MatchedCount != 1 || res.ModifiedCount != 1 {
								errCh <- fmt.Errorf("unexpected res=%+v", res)
								return
							}
						}
					}()
				}
				wg.Wait()
				close(errCh)
				for err := range errCh {
					t.Fatalf("same-id parallel contention error: %v", err)
				}

				raw, err := col.Get([]byte("hot1"))
				if err != nil {
					t.Fatalf("Get(hot1): %v", err)
				}
				m := decodeStoredTestDocMap(t, col, format, raw)
				var got int64
				switch v := m["count"].(type) {
				case int64:
					got = v
				case int32:
					got = int64(v)
				case float64:
					got = int64(v)
				default:
					t.Fatalf("unexpected count type %T (%v)", m["count"], m["count"])
				}
				if got != workers*opsPerWorker {
					t.Fatalf("final count=%d want %d (lost updates)", got, workers*opsPerWorker)
				}
			})
		}
	}
}

func TestMutateCombinerMixedAckSyncedAndVisibleNoDeadlock(t *testing.T) {
	t.Parallel()

	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.mixed_ack",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.mixed_ack")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const docCount = 16
	for i := 0; i < docCount; i++ {
		id := fmt.Sprintf("d%d", i)
		doc := fmt.Sprintf(`{"_id":%q,"count":0}`, id)
		if _, err := col.Insert([]byte(id), []byte(doc)); err != nil {
			t.Fatalf("Insert(%s): %v", id, err)
		}
	}

	srv := NewServer(ServerOptions{
		Backend:     backend,
		Collections: mgr,
	})
	t.Cleanup(func() { _ = srv.Close() })

	var combiner nativewireMutateCombiner
	// Simulate high server concurrency so non-durable visible items join the
	// combiner lane alongside AckSynced/AckFlushed leaders without bypassing.
	srv.inFlight.Store(16)
	defer srv.inFlight.Store(0)

	const workers = 12
	const opsPerWorker = 15
	done := make(chan error, 1)
	go func() {
		var wg sync.WaitGroup
		errCh := make(chan error, workers*opsPerWorker)
		for w := 0; w < workers; w++ {
			w := w
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < opsPerWorker; i++ {
					ack := iwire.AckVisible
					if (w+i)%3 == 0 {
						ack = iwire.AckSynced
					} else if (w+i)%5 == 0 {
						ack = iwire.AckFlushed
					}
					id := []byte(fmt.Sprintf("d%d", (w*opsPerWorker+i)%docCount))
					res, combined := combiner.run(srv, mutateCombineRequest{
						collectionName: "app.mixed_ack",
						collection:     col,
						docID:          id,
						mutation: collections.DocumentMutation{
							Ops: []collections.FieldMutation{
								{Op: collections.FieldOpInc, Path: "count", Value: collections.FieldInt64(1)},
							},
						},
						ack: ack,
					})
					if !combined {
						errCh <- fmt.Errorf("expected request (w=%d,i=%d,ack=%d) to enter combiner", w, i, ack)
						return
					}
					if res.err != nil {
						errCh <- fmt.Errorf("combiner run err (w=%d,i=%d,ack=%d): %w", w, i, ack, res.err)
						return
					}
					if res.res.MatchedCount != 1 || res.res.ModifiedCount != 1 {
						errCh <- fmt.Errorf("unexpected res %+v", res.res)
						return
					}
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			done <- err
			return
		}
		done <- nil
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("deadlock: mixed AckSynced/AckFlushed/AckVisible combiner hung")
	}
}
