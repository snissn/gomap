package nativewire

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func encodeBenchWireDoc(b *testing.B, format collections.DocumentFormat, jsonText string) []byte {
	b.Helper()
	switch format {
	case collections.DocumentFormatTemplateV1:
		out, err := collections.EncodeTemplateV1DocumentJSON([]byte(jsonText))
		if err != nil {
			b.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return out
	case collections.DocumentFormatBSON:
		var doc bson.D
		if err := bson.UnmarshalExtJSON([]byte(jsonText), false, &doc); err != nil {
			b.Fatalf("UnmarshalExtJSON: %v", err)
		}
		raw, err := bson.Marshal(doc)
		if err != nil {
			b.Fatalf("bson.Marshal: %v", err)
		}
		return raw
	default:
		return []byte(jsonText)
	}
}

func BenchmarkNativeRetryWriteCacheReplayZeroAllocs(b *testing.B) {
	var cache nativeRetryWriteCache
	var sid [16]byte
	copy(sid[:], "bench-retry-uuid")
	key := RetryWriteKey{SessionUUID: sid, TxnNumber: 1, StmtID: 0}
	_, _, _, res, err := cache.Reserve(key, iwire.CommandMutateDocuments, 0, nil)
	if err != nil {
		b.Fatalf("Reserve: %v", err)
	}
	reply := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	cache.Complete(res, reply, iwire.AckVisible, nil)

	scratch := make([]byte, 0, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		outcome, out, _, _, err := cache.Reserve(key, iwire.CommandMutateDocuments, 0, scratch[:0])
		if err != nil || outcome != retryOutcomeReplay || len(out) != len(reply) {
			b.Fatalf("Reserve replay outcome=%v len=%d err=%v", outcome, len(out), err)
		}
		scratch = out
	}
}

func BenchmarkTreeDBNativeTier1HotPaths(b *testing.B) {
	formats := []collections.DocumentFormat{
		collections.DocumentFormatTemplateV1,
		collections.DocumentFormatBSON,
		collections.DocumentFormatJSON,
	}
	ctx := context.Background()

	for _, format := range formats {
		b.Run(string(format), func(b *testing.B) {
			db, err := backenddb.Open(backenddb.Options{Dir: b.TempDir()})
			if err != nil {
				b.Fatalf("open db: %v", err)
			}
			defer func() { _ = db.Close() }()
			mgr := collections.NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()

			srv := NewServer(ServerOptions{Collections: mgr, Backend: db, MaxScanDocuments: 10000})
			defer func() { _ = srv.Close() }()

			client, cleanup, err := NewInProcessClient(ctx, srv)
			if err != nil {
				b.Fatalf("NewInProcessClient: %v", err)
			}
			defer func() { _ = cleanup() }()

			meta := collections.CollectionMeta{
				Name:    "bench.users",
				Options: collections.CollectionOptions{DocumentFormat: format},
				Indexes: []collections.IndexDefinition{
					{Name: "dept_1", Field: "dept", ValueType: collections.IndexValueBSONOrderedV2},
					{Name: "age_1", Field: "age", ValueType: collections.IndexValueBSONOrderedV2},
				},
			}
			if _, err := client.CreateCollection(ctx, meta); err != nil {
				b.Fatalf("CreateCollection: %v", err)
			}
			ref := CollectionNameRef("bench.users")

			const seedDocs = 256
			ids := make([][]byte, seedDocs)
			docs := make([][]byte, seedDocs)
			for i := 0; i < seedDocs; i++ {
				id := fmt.Sprintf("u%04d", i)
				ids[i] = []byte(id)
				dept := fmt.Sprintf("dept-%02d", i%8)
				docs[i] = encodeBenchWireDoc(b, format, fmt.Sprintf(`{"_id":%q,"dept":%q,"age":%d,"score":%d,"tags":["a","b"]}`, id, dept, 20+(i%50), i))
			}
			if _, err := client.InsertBatch(ctx, "bench.users", format, ids, docs, AckVisible); err != nil {
				b.Fatalf("InsertBatch: %v", err)
			}

			b.Run("mutate_inc_set", func(b *testing.B) {
				mut := collections.DocumentMutation{
					Ops: []collections.FieldMutation{
						{Op: collections.FieldOpInc, Path: "score", Value: collections.FieldInt64(1)},
						{Op: collections.FieldOpSet, Path: "age", Value: collections.FieldInt64(33)},
					},
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := client.MutateDocument(ctx, ref, ids[i%seedDocs], mut, collections.MutateOptions{}); err != nil {
						b.Fatalf("MutateDocument: %v", err)
					}
				}
			})

			b.Run("mutate_extended", func(b *testing.B) {
				mut := collections.DocumentMutation{
					Ops: []collections.FieldMutation{
						{Op: collections.FieldOpMul, Path: "score", Value: collections.FieldInt64(1)},
						{Op: collections.FieldOpMin, Path: "age", Value: collections.FieldInt64(99)},
						{Op: collections.FieldOpCurrentDate, Path: "touched_at"},
					},
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := client.MutateDocument(ctx, ref, ids[i%seedDocs], mut, collections.MutateOptions{}); err != nil {
						b.Fatalf("MutateDocument extended: %v", err)
					}
				}
			})

			b.Run("covering_count", func(b *testing.B) {
				filter := collections.DocumentFilter{
					Predicates: []collections.FieldPredicate{{Field: "dept", Op: collections.FilterOpEq, Value: collections.FieldString("dept-00")}},
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := client.CountDocuments(ctx, ref, filter, collections.CountOptions{})
					if err != nil || !res.Covering || res.PrimaryDocsRead != 0 {
						b.Fatalf("CountDocuments res=%+v err=%v", res, err)
					}
				}
			})

			b.Run("covering_distinct", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := client.Distinct(ctx, ref, "dept", collections.DocumentFilter{}, collections.DistinctOptions{})
					if err != nil || !res.Covering || res.PrimaryDocsRead != 0 {
						b.Fatalf("Distinct res=%+v err=%v", res, err)
					}
				}
			})

			b.Run("estimated_count", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := client.EstimatedDocumentCount(ctx, ref); err != nil {
						b.Fatalf("EstimatedDocumentCount: %v", err)
					}
				}
			})

			b.Run("find_and_modify", func(b *testing.B) {
				famMut := collections.DocumentMutation{
					Ops: []collections.FieldMutation{{Op: collections.FieldOpInc, Path: "score", Value: collections.FieldInt64(1)}},
				}
				req := collections.FindAndModifyRequest{
					Filter:    collections.DocumentFilter{Predicates: []collections.FieldPredicate{{Field: "dept", Op: collections.FilterOpEq, Value: collections.FieldString("dept-01")}}},
					Mutation:  &famMut,
					ReturnNew: true,
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := client.FindAndModify(ctx, ref, req); err != nil {
						b.Fatalf("FindAndModify: %v", err)
					}
				}
			})

			b.Run("retry_write_replay", func(b *testing.B) {
				var sid [16]byte
				copy(sid[:], "bench-replay-001")
				rctx := WithRetryWriteKey(ctx, sid, 1, 0)
				mut := collections.DocumentMutation{
					Ops: []collections.FieldMutation{{Op: collections.FieldOpInc, Path: "score", Value: collections.FieldInt64(1)}},
				}
				if _, err := client.MutateDocument(rctx, ref, ids[0], mut, collections.MutateOptions{}); err != nil {
					b.Fatalf("seed retryable write: %v", err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := client.MutateDocument(rctx, ref, ids[0], mut, collections.MutateOptions{}); err != nil {
						b.Fatalf("replay retryable write: %v", err)
					}
				}
			})

			b.Run("compressed_zstd", func(b *testing.B) {
				cConn, sConn := net.Pipe()
				srvDone := make(chan struct{})
				go func() {
					defer close(srvDone)
					_ = srv.ServeConn(ctx, sConn)
				}()
				defer func() {
					_ = cConn.Close()
					<-srvDone
				}()
				zClient := NewClient(cConn)
				zClient.SetCompression(CompressionZstd)
				if err := zClient.Hello(ctx); err != nil {
					b.Fatalf("Hello zstd: %v", err)
				}
				bigVal := strings.Repeat("compressible-bench-value-", 24)
				mut := collections.DocumentMutation{
					Ops: []collections.FieldMutation{{Op: collections.FieldOpSet, Path: "note", Value: collections.FieldString(bigVal)}},
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := zClient.MutateDocument(ctx, ref, ids[i%seedDocs], mut, collections.MutateOptions{}); err != nil {
						b.Fatalf("zstd MutateDocument: %v", err)
					}
				}
			})
		})
	}
}
