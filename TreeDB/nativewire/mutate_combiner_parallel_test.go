package nativewire

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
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
