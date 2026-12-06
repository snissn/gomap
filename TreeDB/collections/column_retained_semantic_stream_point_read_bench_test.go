package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

func columnShreddedBlueskyBenchmarkConfig(compression ColumnStoreTypedColumnCompression) *ColumnStoreConfig {
	return &ColumnStoreConfig{
		Enabled: true,
		Columns: []ColumnStoreColumn{
			{Name: "event", Path: "commit.collection", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
			{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
			{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
			{Name: "operation", Path: "commit.operation", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
			{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		},
		SortKey:                 []ColumnSortKey{{Column: "time_us"}},
		RetainedPayload:         ColumnRetainedPayloadNonColumn,
		RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
		Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
		ProfileSupport:          ColumnStoreProfileBenchmarkRelaxed,
		TypedColumnCompression:  compression,
	}
}

func makeBlueskyLikeDocs(n int) ([][]byte, [][]byte) {
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	collections := []string{"app.bsky.feed.like", "app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.graph.follow"}
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("%020d", i+1))
		// Mix timestamps slightly so SortKey: time_us is non-trivial.
		ts := int64(1725500000000000) + int64((i^0x3f))*1000
		col := collections[i%len(collections)]
		did := fmt.Sprintf("did:plc:user%07d", i%50000)
		switch i % 4 {
		case 0:
			docs[i] = []byte(fmt.Sprintf(
				`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"3l3%09d","operation":"create","collection":%q,"rkey":"3l3r%08d","record":{"$type":%q,"createdAt":"2024-09-05T12:00:00.000Z","subject":{"cid":"bafyrei%020d","uri":"at://did:plc:target%06d/app.bsky.feed.post/3l3p%07d"}},"cid":"bafyreic%019d"}}`,
				did, ts, i, col, i, col, i, i%10000, i%10000, i,
			))
		case 1:
			docs[i] = []byte(fmt.Sprintf(
				`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"3l3%09d","operation":"create","collection":%q,"rkey":"3l3r%08d","record":{"$type":%q,"createdAt":"2024-09-05T12:00:01.000Z","langs":["en"],"text":"hello bluesky world message %d with enough text to represent a typical post payload"},"cid":"bafyreic%019d"}}`,
				did, ts, i, col, i, col, i, i,
			))
		case 2:
			docs[i] = []byte(fmt.Sprintf(
				`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"3l3%09d","operation":"create","collection":%q,"rkey":"3l3r%08d","record":{"$type":%q,"createdAt":"2024-09-05T12:00:02.000Z","subject":{"cid":"bafyreir%019d","uri":"at://did:plc:author%06d/app.bsky.feed.post/3l3q%07d"}},"cid":"bafyreic%019d"}}`,
				did, ts, i, col, i, col, i, i%20000, i%20000, i,
			))
		default:
			docs[i] = []byte(fmt.Sprintf(
				`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"3l3%09d","operation":"create","collection":%q,"rkey":"3l3r%08d","record":{"$type":%q,"createdAt":"2024-09-05T12:00:03.000Z","subject":"did:plc:followed%06d"},"cid":"bafyreic%019d"}}`,
				did, ts, i, col, i, col, i%30000, i,
			))
		}
	}
	return ids, docs
}

func BenchmarkColumnShreddedSemanticStreamPointRead(b *testing.B) {
	const totalRows = 65536
	const batchRows = 8192

	ids, docs := makeBlueskyLikeDocs(totalRows)
	cases := []struct {
		name        string
		compression ColumnStoreTypedColumnCompression
	}{
		{name: "none", compression: ColumnStoreTypedColumnCompressionNone},
		{name: "zstd", compression: ColumnStoreTypedColumnCompressionDefault},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			dir := b.TempDir()
			opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
			opts.DisableBackgroundPrune = true
			opts.IndexOuterLeavesInValueLog = true
			opts.ValueLog.PointerThreshold = 1
			d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
			if err != nil {
				b.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
			}
			defer func() { _ = cleanup() }()

			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "bluesky",
				Options: CollectionOptions{
					DocumentFormat:          DocumentFormatJSON,
					ColumnStore:             columnShreddedBlueskyBenchmarkConfig(tc.compression),
					DataRootStoragePolicy:   RootStorageCompressed,
					IndexStateStoragePolicy: RootStorageCompressed,
				},
			}); err != nil {
				b.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("bluesky")
			if err != nil {
				b.Fatalf("OpenCollection: %v", err)
			}
			for start := 0; start < totalRows; start += batchRows {
				end := min(start+batchRows, totalRows)
				if _, err := col.InsertBatch(ids[start:end], docs[start:end]); err != nil {
					b.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
				}
			}
			if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
				MergeInsertOnlyParts:   true,
				TargetMergedPartRows:   totalRows,
				TypedColumnCompression: tc.compression,
			}); err != nil {
				b.Fatalf("ColumnStoreCompact: %v", err)
			}
			// Sanity-check one Get before timing.
			sampleDoc, err := col.Get(ids[totalRows/2])
			if err != nil {
				b.Fatalf("sanity Get: %v", err)
			}
			if !json.Valid(sampleDoc) {
				b.Fatalf("sanity Get returned invalid JSON: %s", sampleDoc)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// Stride across semantic-stream blocks (4096 rows each) just like jsonbench_treedb.
				idx := ((i * 5113) + 17) % totalRows
				got, err := col.Get(ids[idx])
				if err != nil {
					b.Fatalf("Get(%d): %v", idx, err)
				}
				if len(got) == 0 {
					b.Fatalf("Get(%d): empty doc", idx)
				}
			}
		})
	}
}

func BenchmarkSemanticStreamBlockDecodeSingleRow(b *testing.B) {
	_, docs := makeBlueskyLikeDocs(columnRetainedSemanticStreamV1BlockRows)
	rawBlock, err := encodeColumnRetainedSemanticStreamV1RawBlock(docs)
	if err != nil {
		b.Fatalf("encode raw block: %v", err)
	}
	zstdBlock, err := encodeColumnRetainedSemanticStreamV1StoredBlock(rawBlock)
	if err != nil {
		b.Fatalf("encode zstd block: %v", err)
	}
	cases := []struct {
		name  string
		block []byte
	}{
		{name: "none", block: rawBlock},
		{name: "zstd", block: zstdBlock},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				row := uint64((i * 257) % columnRetainedSemanticStreamV1BlockRows)
				got, err := decodeColumnRetainedSemanticStreamV1BlockRowJSON(tc.block, row)
				if err != nil {
					b.Fatalf("decode row %d: %v", row, err)
				}
				if len(got) == 0 {
					b.Fatalf("decode row %d: empty", row)
				}
			}
		})
	}
}
