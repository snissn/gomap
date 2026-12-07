package commitlog

import (
	"fmt"
	"sync"
	"testing"
)

func blueskyCommitLogDocs(n int) []CollectionDocument {
	docs := make([]CollectionDocument, n)
	for i := 0; i < n; i++ {
		docs[i] = CollectionDocument{
			ID: []byte(fmt.Sprintf("bsky-%012d", i)),
			Document: []byte(fmt.Sprintf(
				`{"did":"did:plc:bskyuser%08xabcdef","time_us":%d,"kind":"commit","commit":{"rev":"3lb%010x","operation":"create","collection":"app.bsky.feed.post","rkey":"3lb%010x","record":{"$type":"app.bsky.feed.post","createdAt":"2025-11-15T12:34:56.789Z","text":"Hello Bluesky benchmark post number %d with realistic payload length!"}}}`,
				i%12000, 1730000000000000+int64(i)*1000, i, i, i,
			)),
		}
	}
	return docs
}

func BenchmarkEncodeCollectionInsertBatchByIDPayloadCompressedTo_Bluesky16k(b *testing.B) {
	docs := blueskyCommitLogDocs(16000)

	b.Run("dst_nil", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			payload, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(nil, "bluesky", docs)
			if err != nil {
				b.Fatalf("EncodeCollectionInsertBatchByIDPayloadCompressedTo: %v", err)
			}
			if len(payload) == 0 {
				b.Fatal("empty payload")
			}
		}
	})

	b.Run("dst_reused", func(b *testing.B) {
		var dst []byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			dst, err = EncodeCollectionInsertBatchByIDPayloadCompressedTo(dst[:0], "bluesky", docs)
			if err != nil {
				b.Fatalf("EncodeCollectionInsertBatchByIDPayloadCompressedTo: %v", err)
			}
			if len(dst) == 0 {
				b.Fatal("empty payload")
			}
		}
	})

	b.Run("dst_pooled_parallel", func(b *testing.B) {
		var dstPool sync.Pool
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				var buf []byte
				if v := dstPool.Get(); v != nil {
					buf = (*v.(*[]byte))[:0]
				}
				payload, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(buf, "bluesky", docs)
				if err != nil {
					b.Fatalf("EncodeCollectionInsertBatchByIDPayloadCompressedTo: %v", err)
				}
				if len(payload) == 0 {
					b.Fatal("empty payload")
				}
				p := payload
				dstPool.Put(&p)
			}
		})
	})
}
