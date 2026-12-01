package collections

import (
	"bytes"
	"errors"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/tree"
)

// nativeDomainRead borrows a domain and the exact enclosing complete cut's
// Snapshot. Its containing read scope must retain BOTH owners through all
// operations and borrowed result use, and scrub this value before releasing
// either. It grants no independent view/pin/source or pointer-resolution
// authority. Public read-scope activation is separate from this metadata merge.
type nativeDomainRead struct {
	domain  *nativeDomainState
	base    backenddb.SnapshotRootReader
	hasBase bool
}

// nativeDomainReadScratch belongs to the caller's preadmitted read scope. A
// scratch instance cannot serve overlapping operations or outstanding entries.
type nativeDomainReadScratch struct {
	key, leaf [page.PageSize]byte
	successor tree.OwnedSuccessorScratch
	leafRef   page.LeafLogPtr
	leafValid bool
}

func newNativeDomainRead(domain *nativeDomainState, basis *backenddb.Snapshot) (nativeDomainRead, error) {
	if domain == nil || domain.refs.Load() <= 0 {
		return nativeDomainRead{}, backenddb.ErrNativeSemanticUnsupported
	}
	base, err := basis.NativeReaderAtRoot(domain.baseRoot)
	if err != nil && !(domain.baseRoot == 0 && errors.Is(err, tree.ErrKeyNotFound)) {
		return nativeDomainRead{}, err
	}
	return nativeDomainRead{domain: domain, base: base, hasBase: domain.baseRoot != 0}, nil
}

func nativeDomainRecordEntry(row memtable.COWRecord) node.LeafEntry {
	return node.LeafEntry{Key: nativeBorrowedStringBytes(row.Key), Value: nativeBorrowedStringBytes(row.Value), ValuePtr: row.Ptr, Flags: row.Flags, Revision: row.Revision}
}

// nativeParHasMemoryLayers reports whether this domain has any in-memory
// delta layers (pending, captured, or pending typed deltas) that must be
// merged with the physical base root.
func (d *nativeDomainState) nativeParHasMemoryLayers() bool {
	if d == nil {
		return true
	}
	if d.pending != nil && d.pending.Len() > 0 {
		return true
	}
	if d.captured != nil {
		return true
	}
	if d.typed != nil {
		return true
	}
	return false
}

// seekMemoryGE resolves the smallest key in [start, end) across newest-first
// in-memory layers (pending, then captured newest-to-oldest). Equal-key
// candidates preserve the newest layer's entry, including tombstones.
// The returned entry borrows immutable generation-owned memory.
func (d *nativeDomainState) seekMemoryGE(start, end []byte) (node.LeafEntry, bool) {
	if d == nil || (start != nil && end != nil && bytes.Compare(start, end) >= 0) {
		return node.LeafEntry{}, false
	}
	var best node.LeafEntry
	found := false
	if d.pending != nil {
		if row, ok := d.pending.SeekGE(start, end); ok {
			best, found = nativeDomainRecordEntry(row), true
		}
	}
	for source := d.captured; source != nil; source = source.older {
		if row, ok := source.source.root.SeekGE(start, end); ok {
			if !found || bytes.Compare(nativeBorrowedStringBytes(row.Key), best.Key) < 0 {
				best, found = nativeDomainRecordEntry(row), true
			}
		}
	}
	return best, found
}

// getEntry preserves tombstones and pointer metadata. Only the enclosing
// captured merge suppresses deletions and resolves values using its exact
// source resources. An absent newer source never suppresses an older source.
// memoryEntry resolves the original newest-first logical sources. A false
// result requires a physical base lookup; it never changes that precedence.
func (r *nativeDomainRead) memoryEntry(key []byte) (node.LeafEntry, bool, error) {
	if r == nil || r.domain == nil {
		return node.LeafEntry{}, true, backenddb.ErrNativeSemanticUnsupported
	}
	if r.domain.pending != nil {
		if row, ok := r.domain.pending.Get(key); ok {
			return nativeDomainRecordEntry(row), true, nil
		}
	}
	if row, ok := r.domain.captured.get(key); ok {
		return nativeDomainRecordEntry(row), true, nil
	}
	if !r.hasBase {
		return node.LeafEntry{}, true, tree.ErrKeyNotFound
	}
	return node.LeafEntry{}, false, nil
}

func (r *nativeDomainRead) baseEntry(key []byte, scratch *nativeDomainReadScratch, readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)) (node.LeafEntry, error) {
	if scratch == nil {
		return node.LeafEntry{}, backenddb.ErrNativeSemanticUnsupported
	}
	return r.base.GetEntryExactWithFixedScratch(key, scratch.key[:], scratch.leaf[:], readLeaf)
}

func (r *nativeDomainRead) getEntry(key []byte, scratch *nativeDomainReadScratch, readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)) (node.LeafEntry, error) {
	entry, resolved, err := r.memoryEntry(key)
	if resolved {
		return entry, err
	}
	return r.baseEntry(key, scratch, readLeaf)
}

// seekGE merges one candidate per original finite physical source. Sources are
// visited newest first; equal-key candidates therefore preserve the newest
// final effect, including a tombstone. It creates no cursor, source array,
// key copy or catalog walk. The base read runs last because it borrows scratch.
func (r *nativeDomainRead) seekGE(start, end []byte, scratch *nativeDomainReadScratch, readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)) (node.LeafEntry, bool, error) {
	return r.seek(start, end, scratch, readLeaf, false, nil)
}

// seek uses one admitted predecessor/successor probe per original source.
// inspect runs BEFORE each probe, including empty and shadowed sources.
func (r *nativeDomainRead) seek(start, end []byte, scratch *nativeDomainReadScratch, readLeaf func(page.LeafLogPtr, []byte) ([]byte, error), reverse bool, inspect func() error) (node.LeafEntry, bool, error) {
	return r.seekWithCursor(start, end, scratch, readLeaf, reverse, inspect, nil, false, nil)
}

// The optional cursor changes only physical traversal. The original finite
// memory sources, newest-wins ordering and inspection of every probe are shared
// by point successors and streaming consumers.
func (r *nativeDomainRead) seekWithCursor(start, end []byte, scratch *nativeDomainReadScratch, readLeaf func(page.LeafLogPtr, []byte) ([]byte, error), reverse bool, inspect func() error, cursor *nativeDomainCursor, forward bool, admit func(uint64) error) (node.LeafEntry, bool, error) {
	if r == nil || r.domain == nil || (cursor == nil && scratch == nil) {
		return node.LeafEntry{}, false, backenddb.ErrNativeSemanticUnsupported
	}
	// An iterator's original lower bound constrains BOTH source families,
	// including arbitrary backward Seek, just as the maintained tree cursor.
	if cursor != nil && cursor.start != nil && bytes.Compare(start, cursor.start) < 0 {
		start = cursor.start
	}
	if start != nil && end != nil && bytes.Compare(start, end) >= 0 {
		return node.LeafEntry{}, false, nil
	}
	var best node.LeafEntry
	found := false
	probe := func(root *memtable.COWRoot) error {
		if inspect != nil {
			if err := inspect(); err != nil {
				return err
			}
		}
		var row memtable.COWRecord
		var ok bool
		if reverse {
			row, ok = root.SeekLT(start, end)
		} else {
			row, ok = root.SeekGE(start, end)
		}
		if ok && (!found || (!reverse && bytes.Compare(nativeBorrowedStringBytes(row.Key), best.Key) < 0) || (reverse && bytes.Compare(nativeBorrowedStringBytes(row.Key), best.Key) > 0)) {
			best, found = nativeDomainRecordEntry(row), true
		}
		return nil
	}
	if r.domain.pending != nil {
		if err := probe(r.domain.pending); err != nil {
			return node.LeafEntry{}, false, err
		}
	}
	for source := r.domain.captured; source != nil; source = source.older {
		if err := probe(source.source.root); err != nil {
			return node.LeafEntry{}, false, err
		}
	}
	if r.hasBase {
		if inspect != nil {
			if err := inspect(); err != nil {
				return node.LeafEntry{}, false, err
			}
		}
		var entry node.LeafEntry
		var ok bool
		var err error
		if cursor != nil {
			entry, ok, err = cursor.physicalEntry(start, readLeaf, forward, admit, inspect)
		} else if reverse {
			entry, ok, err = r.base.SeekLTEntryWithFixedScratch(start, end, scratch.key[:], scratch.leaf[:], &scratch.successor, readLeaf)
		} else {
			entry, ok, err = r.base.SeekGEEntryWithFixedScratch(start, end, scratch.key[:], scratch.leaf[:], &scratch.successor, readLeaf)
		}
		if err != nil {
			return node.LeafEntry{}, false, err
		}
		if ok && (!found || (!reverse && bytes.Compare(entry.Key, best.Key) < 0) || (reverse && bytes.Compare(entry.Key, best.Key) > 0)) {
			best, found = entry, true
		}
	}
	return best, found, nil
}
