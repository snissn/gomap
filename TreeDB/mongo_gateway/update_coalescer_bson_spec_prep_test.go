package mongogateway

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func buildSpecPrepUpdateMultiFieldCommand(tb testing.TB, collName string, id int64, round int64) wire.Document {
	tb.Helper()
	return mustDocument(tb, bson.D{
		{Key: "update", Value: collName},
		{Key: "$db", Value: "app"},
		{Key: "updates", Value: bson.A{
			bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: id}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{
					{Key: "n", Value: round},
					{Key: "s1", Value: fmt.Sprintf("val-%06d", round)},
					{Key: "s2", Value: fmt.Sprintf("tag-%06d", id+round)},
					{Key: "n2", Value: id*10 + round},
				}}}},
			},
		}},
	})
}

func TestMongoUpdateCoalescerBSONSetSpecPrepConcurrency(t *testing.T) {
	t.Parallel()

	for _, maxDelay := range []time.Duration{0, 50 * time.Microsecond} {
		maxDelay := maxDelay
		delayLabel := "lf_zero_delay"
		if maxDelay > 0 {
			delayLabel = "channel_delay"
		}
		for _, workers := range []int{1, 4, 16, 32} {
			workers := workers
			t.Run(fmt.Sprintf("%s/w%d", delayLabel, workers), func(t *testing.T) {
				t.Parallel()
				const docsPerWorker = 4
				docCount := workers * docsPerWorker
				s, collName := openUpdateCoalescerBenchServer(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, docCount)
				defer func() { _ = s.Close() }()
				s.Server.UpdateCoalescingMaxDelay = maxDelay

				ctx := context.Background()
				var wg sync.WaitGroup
				errCh := make(chan error, workers)
				for w := 0; w < workers; w++ {
					w := w
					wg.Add(1)
					go func() {
						defer wg.Done()
						base := w * docsPerWorker
						for round := int64(1); round <= 4; round++ {
							for j := 0; j < docsPerWorker; j++ {
								cmd := buildSpecPrepUpdateMultiFieldCommand(t, collName, int64(base+j), round)
								resp, err := s.Server.commandResponse(ctx, "update", cmd, nil, 0)
								if err != nil {
									errCh <- fmt.Errorf("w=%d round=%d j=%d err=%v", w, round, j, err)
									return
								}
								if !mongoCommandResponseOK(resp) {
									errCh <- fmt.Errorf("w=%d round=%d j=%d not ok: %s", w, round, j, resp)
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
			})
		}
	}
}

func TestMongoUpdateCoalescerBSONSetSpecPrepInvalidFallback(t *testing.T) {
	t.Parallel()

	s, collName := openUpdateCoalescerBenchServer(t, t.TempDir(), treedb.ProfileCommandWALRelaxed, 8)
	defer func() { _ = s.Close() }()
	col, err := s.Server.openCollectionForMutation("app." + collName)
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}

	// Valid item prepares cleanly.
	validItem, err := parseMongoUpdateItem(0, mustDocument(t, bson.D{
		{Key: "q", Value: bson.D{{Key: "_id", Value: int64(0)}}},
		{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "n", Value: int64(42)}}}}},
	}))
	if err != nil {
		t.Fatalf("parse valid item: %v", err)
	}
	prepareMongoUpdateItemBSONSetSpec(col, &validItem)
	if !validItem.bsonSetSpec.Prepared() {
		t.Fatal("expected validItem.bsonSetSpec.Prepared() == true")
	}

	// Synthetically invalid BSONSetField (e.g., malformed raw value or invalid key)
	// must NOT mark bsonSetSpec prepared and must still return an error when executed.
	invalidCases := []struct {
		name   string
		fields []collections.BSONSetField
	}{
		{
			name:   "invalid_key",
			fields: []collections.BSONSetField{{Key: "$bad", Value: bson.RawValue{Type: bson.TypeInt64, Value: bsoncore.AppendInt64(nil, 1)}}},
		},
		{
			name:   "malformed_raw_value",
			fields: []collections.BSONSetField{{Key: "n", Value: bson.RawValue{Type: bson.TypeInt64, Value: []byte{1, 2, 3}}}},
		},
		{
			name: "duplicate_key",
			fields: []collections.BSONSetField{
				{Key: "n", Value: bson.RawValue{Type: bson.TypeInt64, Value: bsoncore.AppendInt64(nil, 1)}},
				{Key: "n", Value: bson.RawValue{Type: bson.TypeInt64, Value: bsoncore.AppendInt64(nil, 2)}},
			},
		},
	}

	for _, tc := range invalidCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			badItem := validItem
			badItem.bsonSetSpec = collections.BSONSetUpdateSpec{}
			badItem.bsonSetFields = tc.fields
			badItem.bsonSetFieldsOK = true
			prepareMongoUpdateItemBSONSetSpec(col, &badItem)
			if badItem.bsonSetSpec.Prepared() {
				t.Fatalf("expected invalid case %s not to prepare spec", tc.name)
			}
			_, _, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges([]collections.BSONSetUpdateBatchItem{
				{DocumentID: badItem.key, Fields: badItem.bsonSetFields, Spec: badItem.bsonSetSpec},
			})
			if err == nil {
				t.Fatalf("expected batch error for invalid case %s", tc.name)
			}
		})
	}
}

func BenchmarkMongoUpdateCoalescerBSONSetSpecPrepW16(b *testing.B) {
	const (
		writers       = 16
		docsPerWriter = 16
	)
	docCount := writers * docsPerWriter
	s, collName := openUpdateCoalescerBenchServer(b, b.TempDir(), treedb.ProfileCommandWALRelaxed, docCount)
	defer func() { _ = s.Close() }()

	perWriterCmds := make([][]wire.Document, writers)
	for w := 0; w < writers; w++ {
		cmds := make([]wire.Document, docsPerWriter*2)
		base := w * docsPerWriter
		for i := 0; i < docsPerWriter; i++ {
			cmds[i] = buildSpecPrepUpdateMultiFieldCommand(b, collName, int64(base+i), 1)
			cmds[docsPerWriter+i] = buildSpecPrepUpdateMultiFieldCommand(b, collName, int64(base+i), 2)
		}
		perWriterCmds[w] = cmds
	}

	ctx := context.Background()
	if resp, err := s.Server.commandResponse(ctx, "update", perWriterCmds[0][0], nil, 0); err != nil || !mongoCommandResponseOK(resp) {
		b.Fatalf("warm update: resp=%s err=%v", resp, err)
	}

	var nextOp atomic.Int64
	var firstErr atomic.Pointer[error]
	b.ReportAllocs()
	b.ResetTimer()
	var wg sync.WaitGroup
	wg.Add(writers)
	for w := 0; w < writers; w++ {
		cmds := perWriterCmds[w]
		go func() {
			defer wg.Done()
			localIdx := 0
			for {
				idx := int(nextOp.Add(1) - 1)
				if idx >= b.N {
					return
				}
				cmd := cmds[localIdx%len(cmds)]
				localIdx++
				resp, err := s.Server.commandResponse(ctx, "update", cmd, nil, 0)
				if err != nil {
					firstErr.CompareAndSwap(nil, &err)
					return
				}
				if !mongoCommandResponseOK(resp) {
					e := fmt.Errorf("update not ok: %s", resp)
					firstErr.CompareAndSwap(nil, &e)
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
