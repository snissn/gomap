package db

import "github.com/snissn/gomap/TreeDB/pager"

const (
	maxPhysicalRootRewriteEntries = 4096
	maxPhysicalRootRewriteHops    = 64
)

// recordPhysicalRootRewrite records that a storage-preserving maintenance
// operation (such as ValueLogRewriteOnline or LeafGenerationPack) replaced
// oldRootID with newRootID in pager p without modifying any logical keys or
// values in that root.
func (db *DB) recordPhysicalRootRewrite(p *pager.Pager, oldRootID, newRootID uint64) {
	if db == nil || p == nil || oldRootID == 0 || newRootID == 0 || oldRootID == newRootID {
		return
	}
	db.physicalRootRewritesMu.Lock()
	defer db.physicalRootRewritesMu.Unlock()
	if db.physicalRootRewritesPager != p || db.physicalRootRewrites == nil || len(db.physicalRootRewrites) >= maxPhysicalRootRewriteEntries {
		db.physicalRootRewritesPager = p
		db.physicalRootRewrites = make(map[uint64]uint64, 64)
	}
	db.physicalRootRewrites[oldRootID] = newRootID
}

// recordPhysicalRootRewrites records a batch of storage-preserving root
// replacements in pager p.
func (db *DB) recordPhysicalRootRewrites(p *pager.Pager, relocations map[uint64]uint64) {
	if db == nil || p == nil || len(relocations) == 0 {
		return
	}
	db.physicalRootRewritesMu.Lock()
	defer db.physicalRootRewritesMu.Unlock()
	if db.physicalRootRewritesPager != p || db.physicalRootRewrites == nil || len(db.physicalRootRewrites)+len(relocations) >= maxPhysicalRootRewriteEntries {
		db.physicalRootRewritesPager = p
		db.physicalRootRewrites = make(map[uint64]uint64, max(64, len(relocations)))
	}
	for oldRootID, newRootID := range relocations {
		if oldRootID == 0 || newRootID == 0 || oldRootID == newRootID {
			continue
		}
		db.physicalRootRewrites[oldRootID] = newRootID
	}
}

// IsPhysicalRootRewrite reports whether newRootID is reachable from oldRootID
// in pager p solely through storage-preserving physical root rewrites
// (ValueLogRewriteOnline / LeafGenerationPack) with zero logical mutations.
func (db *DB) IsPhysicalRootRewrite(p *pager.Pager, oldRootID, newRootID uint64) bool {
	if db == nil || p == nil || oldRootID == 0 || newRootID == 0 {
		return false
	}
	if oldRootID == newRootID {
		return true
	}
	db.physicalRootRewritesMu.RLock()
	defer db.physicalRootRewritesMu.RUnlock()
	if db.physicalRootRewritesPager != p || len(db.physicalRootRewrites) == 0 {
		return false
	}
	cur := oldRootID
	for hops := 0; hops < maxPhysicalRootRewriteHops; hops++ {
		next, ok := db.physicalRootRewrites[cur]
		if !ok || next == 0 || next == cur {
			return false
		}
		if next == newRootID {
			return true
		}
		cur = next
	}
	return false
}
