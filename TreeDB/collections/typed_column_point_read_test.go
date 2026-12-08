package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestColumnShreddedSemanticStreamPointReadParityCompactionReopenAndConcurrent(t *testing.T) {
	const totalRows = 4500
	const batchRows = 1500
	ids, docs := makeBlueskyLikeDocs(totalRows)
	// Inject a few rows with null and absent nullable declared fields to test
	// nullable point decoding thoroughly.
	docs[0] = []byte(`{"did":null,"time_us":1725500000000001,"kind":"identity","commit":{"rev":"r0"},"extra":{"note":"null_did_no_event_op"}}`)
	docs[1] = []byte(`{"did":"did:plc:onlydid","time_us":1725500000000002,"commit":{"rev":"r1"},"extra":{"note":"absent_kind_event_op"}}`)

	codecs := []struct {
		name        string
		compression ColumnStoreTypedColumnCompression
	}{
		{name: "none", compression: ColumnStoreTypedColumnCompressionNone},
		{name: "zstd", compression: ColumnStoreTypedColumnCompressionDefault},
		{name: "lz4", compression: ColumnStoreTypedColumnCompressionLZ4},
		{name: "snappy", compression: ColumnStoreTypedColumnCompressionSnappy},
		{name: "minlz", compression: TypedColumnCompressionMinLZ},
	}

	for _, tc := range codecs {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			openCol := func() (*backenddb.DB, func() error, *Collection) {
				opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
				opts.DisableBackgroundPrune = true
				opts.IndexOuterLeavesInValueLog = true
				opts.ValueLog.PointerThreshold = 1
				d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
				if err != nil {
					t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
				}
				mgr := NewCollectionManager(d)
				col, err := mgr.OpenCollection("bluesky")
				if err != nil {
					if _, err := mgr.CreateCollection(&CollectionMeta{
						Name: "bluesky",
						Options: CollectionOptions{
							DocumentFormat:          DocumentFormatJSON,
							ColumnStore:             columnShreddedBlueskyBenchmarkConfig(tc.compression),
							DataRootStoragePolicy:   RootStorageCompressed,
							IndexStateStoragePolicy: RootStorageCompressed,
						},
					}); err != nil {
						_ = cleanup()
						t.Fatalf("CreateCollection: %v", err)
					}
					col, err = mgr.OpenCollection("bluesky")
					if err != nil {
						_ = cleanup()
						t.Fatalf("OpenCollection: %v", err)
					}
				}
				return d, cleanup, col
			}

			_, cleanup, col := openCol()
			for start := 0; start < totalRows; start += batchRows {
				end := min(start+batchRows, totalRows)
				if _, err := col.InsertBatch(ids[start:end], docs[start:end]); err != nil {
					_ = cleanup()
					t.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
				}
			}

			sampleIndices := []int{0, 1, 2, 17, 4095, 4096, totalRows - 1}
			verifySamples := func(stage string, c *Collection) {
				for _, idx := range sampleIndices {
					got, err := c.Get(ids[idx])
					if err != nil {
						t.Fatalf("%s Get(row=%d): %v", stage, idx, err)
					}
					assertJSONEqualSemanticStream(t, ids[idx], got, docs[idx])
				}
			}

			// 1. Pre-compaction point reads (hits single-code lookup + 2-hit dict admission + cached reads).
			verifySamples("pre-compact", col)
			verifySamples("pre-compact-warm", col)

			// 2. Post-compaction point reads (merged part with SortKey: time_us permutation).
			if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
				MergeInsertOnlyParts:   true,
				TargetMergedPartRows:   totalRows,
				TypedColumnCompression: tc.compression,
			}); err != nil {
				_ = cleanup()
				t.Fatalf("ColumnStoreCompact: %v", err)
			}
			verifySamples("post-compact", col)
			verifySamples("post-compact-warm", col)

			// 3. Concurrent point reads under -race.
			var wg sync.WaitGroup
			errCh := make(chan error, 8)
			for w := 0; w < 8; w++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					for i := 0; i < 32; i++ {
						idx := (worker*97 + i*131) % totalRows
						got, err := col.Get(ids[idx])
						if err != nil {
							errCh <- fmt.Errorf("worker %d Get(%d): %w", worker, idx, err)
							return
						}
						if !json.Valid(got) {
							errCh <- fmt.Errorf("worker %d Get(%d): invalid JSON", worker, idx)
							return
						}
					}
				}(w)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				_ = cleanup()
				t.Fatal(err)
			}

			if err := cleanup(); err != nil {
				t.Fatalf("close: %v", err)
			}

			// 4. Cold reopen point reads.
			_, cleanup2, col2 := openCol()
			defer func() { _ = cleanup2() }()
			verifySamples("reopen", col2)
			verifySamples("reopen-warm", col2)
		})
	}
}

func TestDecodeColumnRetainedSemanticStreamV1BlockRowObjectRejectsMalformed(t *testing.T) {
	_, docs := makeBlueskyLikeDocs(16)
	rawBlock, err := encodeColumnRetainedSemanticStreamV1RawBlock(docs)
	if err != nil {
		t.Fatalf("encode raw block: %v", err)
	}
	// Trailing bytes must be rejected.
	withTrailing := append(append([]byte(nil), rawBlock...), 0x00)
	if _, err := decodeColumnRetainedSemanticStreamV1BlockRowObject(withTrailing, 0); err == nil {
		t.Fatal("expected error for trailing bytes")
	}
	// Truncated block must be rejected.
	if _, err := decodeColumnRetainedSemanticStreamV1BlockRowObject(rawBlock[:len(rawBlock)-3], 0); err == nil {
		t.Fatal("expected error for truncated block")
	}
	// Out-of-range row must be rejected.
	if _, err := decodeColumnRetainedSemanticStreamV1BlockRowObject(rawBlock, 16); err == nil {
		t.Fatal("expected error for out-of-range row")
	}
}
