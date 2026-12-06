package db

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/batch"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/tree"
)

func TestOrderedRootColdBuild_PropagatesInternalPrefixCompression(t *testing.T) {
	database, err := Open(Options{
		Dir:                            t.TempDir(),
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	const totalRows = 400
	keys := make([][]byte, totalRows)
	vals := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		keys[i] = []byte(fmt.Sprintf("tenant/acme/collection/events/partition-0001/row-%06d-redundant-suffix-padding", i))
		vals[i] = bytes.Repeat([]byte{byte('a' + (i % 26))}, 48)
	}
	fullKeyLen := len(keys[0])

	verifyCompressedInternalRoot := func(t *testing.T, p *pager.Pager, rootID uint64) {
		t.Helper()
		if rootID == 0 {
			t.Fatalf("expected non-zero rootID")
		}
		buf, err := p.Get(rootID)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", rootID, err)
		}
		n := node.NewNode(buf)
		if n.Type() != page.PageTypeInternal {
			t.Fatalf("expected internal root page, got type=%v", n.Type())
		}
		if !n.InternalPrefixCompressedEnabled() {
			t.Fatalf("expected InternalPrefixCompressedEnabled() == true on cold-built internal root")
		}
		if !n.InternalCompactChildRefsEnabled() {
			t.Fatalf("expected InternalCompactChildRefsEnabled() == true on cold-built internal root")
		}
		if n.Count() < 2 {
			t.Fatalf("expected >= 2 internal entries, got %d", n.Count())
		}
		shortened := false
		for i := uint16(1); i < n.Count(); i++ {
			entry, err := n.GetInternalEntry(i)
			if err != nil {
				t.Fatalf("GetInternalEntry(%d): %v", i, err)
			}
			if len(entry.Key) < fullKeyLen {
				shortened = true
				break
			}
		}
		if !shortened {
			t.Fatalf("expected ShortestSeparators to shorten at least one internal separator below full key length %d", fullKeyLen)
		}

		// Verify all keys and values are readable back from the cold-built root.
		tr := tree.New(p, nil, rootID)
		it := tr.Iterator(nil, nil)
		defer it.Close()
		count := 0
		for ; it.Valid(); it.Next() {
			if count >= totalRows {
				t.Fatalf("iterator yielded more than %d rows", totalRows)
			}
			if !bytes.Equal(it.UnsafeKey(), keys[count]) {
				t.Fatalf("row %d key mismatch: got %q want %q", count, it.UnsafeKey(), keys[count])
			}
			if !bytes.Equal(it.UnsafeValue(), vals[count]) {
				t.Fatalf("row %d val mismatch", count)
			}
			count++
		}
		if err := it.Error(); err != nil {
			t.Fatalf("iterator error: %v", err)
		}
		if count != totalRows {
			t.Fatalf("iterator yielded %d rows, want %d", count, totalRows)
		}
	}

	t.Run("delta_batch_cold_build", func(t *testing.T) {
		b := batch.New(nil, database.InlineThreshold())
		defer b.Close()
		for i := 0; i < totalRows; i++ {
			if err := b.Set(keys[i], vals[i]); err != nil {
				t.Fatalf("batch.Set(%d): %v", i, err)
			}
		}
		database.mu.Lock()
		opts := defaultOrderedRootPublishOptions(database)
		rootID, _, _, err := database.publishOrderedRootDeltaBatch(0, b, opts)
		idx := database.idx.Load()
		database.mu.Unlock()
		if err != nil {
			t.Fatalf("publishOrderedRootDeltaBatch(baseRoot=0): %v", err)
		}
		verifyCompressedInternalRoot(t, idx.pager, rootID)
	})

	t.Run("native_cold_scan", func(t *testing.T) {
		basis := database.AcquireSnapshot()
		defer basis.Close()
		group, err := database.BeginRootPublicationBuildGroupFromSnapshot(basis)
		if err != nil {
			t.Fatalf("BeginRootPublicationBuildGroupFromSnapshot: %v", err)
		}
		defer group.Close()

		rootID, err := group.BuildNativeOrderedRootColdScan(OrderedRootColdScanPublishInput{
			EntryCount:      totalRows,
			ImmutableSlices: true,
			Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
				for i := 0; i < totalRows; i++ {
					if err := emit(keys[i], vals[i], page.ValuePtr{}, node.FlagInline, page.EntryRevision(i+1)); err != nil {
						return err
					}
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("BuildNativeOrderedRootColdScan: %v", err)
		}
		verifyCompressedInternalRoot(t, group.idx.pager, rootID)
	})

	t.Run("iterator_cold_build", func(t *testing.T) {
		mt := memtable.NewAppendOnlyWithEntryCapacity(totalRows)
		for i := 0; i < totalRows; i++ {
			mt.SetEntry(keys[i], vals[i], page.ValuePtr{}, node.FlagInline)
		}
		it := mt.NewIterator(nil, nil)

		opts := defaultOrderedRootPublishOptions(database)
		rootID, _, _, _, _, err := database.publishOrderedRootIterator(0, it, opts, false)
		idx := database.idx.Load()
		if err != nil {
			t.Fatalf("publishOrderedRootIterator(baseRoot=0): %v", err)
		}
		verifyCompressedInternalRoot(t, idx.pager, rootID)
	})
}
