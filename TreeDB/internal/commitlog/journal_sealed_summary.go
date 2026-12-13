package commitlog

import (
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

const maxSealedCommandWALSegmentSummaries = 256

// SealedCommandWALSegmentSummary holds an immutable in-process summary of a
// command-WAL segment sealed by CommandJournal in the current process.
// Callers MUST revalidate physical file identity and size before trusting it.
type SealedCommandWALSegmentSummary struct {
	Lane           int
	SegmentSeq     uint64
	Identity       rootpublication.StableIdentity
	FileSize       int64
	ModTime        time.Time
	MinLSN         uint64
	MaxLSN         uint64
	Frames         uint64
	LogicalSize    int64
	ScannedBytes   int64
	ContiguousLSNs bool
	Typed          bool
	EmptyFixed     bool
	Fixed          bool
}

type activeSegmentSummaryTracker struct {
	inProcess      bool
	minLSN         uint64
	maxLSN         uint64
	lastLSN        uint64
	frames         uint64
	contiguousLSNs bool
}

func (t *activeSegmentSummaryTracker) reset(inProcess bool) {
	*t = activeSegmentSummaryTracker{
		inProcess:      inProcess,
		contiguousLSNs: true,
	}
}

func (t *activeSegmentSummaryTracker) recordLSN(lsn uint64) {
	if !t.inProcess || lsn == 0 {
		return
	}
	if t.frames == 0 {
		t.minLSN = lsn
		t.maxLSN = lsn
		t.lastLSN = lsn
		t.frames = 1
		return
	}
	if lsn != t.lastLSN+1 {
		t.contiguousLSNs = false
	}
	if lsn < t.minLSN {
		t.minLSN = lsn
	}
	if lsn > t.maxLSN {
		t.maxLSN = lsn
	}
	t.lastLSN = lsn
	t.frames++
}

type sealedCommandWALSummaryCache struct {
	mu      sync.Mutex
	maxSize int
	bySeq   map[uint64]SealedCommandWALSegmentSummary
	order   []uint64
}

func (c *sealedCommandWALSummaryCache) limit() int {
	if c.maxSize > 0 {
		return c.maxSize
	}
	return maxSealedCommandWALSegmentSummaries
}

func (c *sealedCommandWALSummaryCache) compactOrderLocked(limit int) {
	if len(c.bySeq) == 0 {
		c.order = c.order[:0]
		if cap(c.order) > limit*2 {
			c.order = nil
		}
		return
	}
	for len(c.order) > 0 {
		if _, ok := c.bySeq[c.order[0]]; ok {
			break
		}
		c.order = c.order[1:]
	}
	if len(c.order) > limit || len(c.order) > 2*len(c.bySeq) {
		live := c.order[:0]
		for _, seq := range c.order {
			if _, ok := c.bySeq[seq]; ok {
				live = append(live, seq)
			}
		}
		c.order = live
	}
	if cap(c.order) > limit*2 && len(c.order) <= limit {
		compacted := make([]uint64, len(c.order), limit)
		copy(compacted, c.order)
		c.order = compacted
	}
}

func (c *sealedCommandWALSummaryCache) put(summary SealedCommandWALSegmentSummary) {
	if c == nil || summary.SegmentSeq == 0 || !rootpublication.SamePhysicalIdentity(summary.Identity, summary.Identity) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	limit := c.limit()
	if c.bySeq == nil {
		c.bySeq = make(map[uint64]SealedCommandWALSegmentSummary)
	}
	if _, exists := c.bySeq[summary.SegmentSeq]; !exists {
		for len(c.bySeq) >= limit && len(c.order) > 0 {
			oldest := c.order[0]
			c.order = c.order[1:]
			delete(c.bySeq, oldest)
		}
		c.compactOrderLocked(limit)
		c.order = append(c.order, summary.SegmentSeq)
	}
	c.bySeq[summary.SegmentSeq] = summary
}

func (c *sealedCommandWALSummaryCache) lookup(seq uint64, identity rootpublication.StableIdentity, fileSize int64) (SealedCommandWALSegmentSummary, bool) {
	if c == nil || seq == 0 {
		return SealedCommandWALSegmentSummary{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	summary, ok := c.bySeq[seq]
	if !ok {
		return SealedCommandWALSegmentSummary{}, false
	}
	if !rootpublication.SamePhysicalIdentity(identity, summary.Identity) || fileSize != summary.FileSize {
		return SealedCommandWALSegmentSummary{}, false
	}
	return summary, true
}

func (c *sealedCommandWALSummaryCache) evict(seq uint64) {
	if c == nil || seq == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.bySeq, seq)
	c.compactOrderLocked(c.limit())
}

func (c *sealedCommandWALSummaryCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.bySeq)
	c.order = c.order[:0]
}

// LookupSealedSegmentSummary returns the cached in-process summary for a closed
// segment if and only if seq is cached and both the physical file identity and
// file size match the sealed segment.
func (j *CommandJournal) LookupSealedSegmentSummary(seq uint64, identity rootpublication.StableIdentity, fileSize int64) (SealedCommandWALSegmentSummary, bool) {
	if j == nil || seq == 0 {
		return SealedCommandWALSegmentSummary{}, false
	}
	return j.sealedSummaries.lookup(seq, identity, fileSize)
}

// EvictSealedSegmentSummary removes a cached sealed segment summary once the
// segment has been unlinked or recycled.
func (j *CommandJournal) EvictSealedSegmentSummary(seq uint64) {
	if j == nil || seq == 0 {
		return
	}
	j.sealedSummaries.evict(seq)
}

// LookupSealedSegmentSummary returns the cached in-process summary for a closed
// segment on lane if and only if physical file identity and size match.
func (p *CommandJournalPool) LookupSealedSegmentSummary(lane int, seq uint64, identity rootpublication.StableIdentity, fileSize int64) (SealedCommandWALSegmentSummary, bool) {
	if p == nil || lane < 0 || lane >= len(p.lanes) || p.lanes[lane] == nil {
		return SealedCommandWALSegmentSummary{}, false
	}
	return p.lanes[lane].LookupSealedSegmentSummary(seq, identity, fileSize)
}

// EvictSealedSegmentSummary removes a cached sealed segment summary for lane/seq.
func (p *CommandJournalPool) EvictSealedSegmentSummary(lane int, seq uint64) {
	if p == nil || lane < 0 || lane >= len(p.lanes) || p.lanes[lane] == nil {
		return
	}
	p.lanes[lane].EvictSealedSegmentSummary(seq)
}

func (j *CommandJournal) publishSealedSummaryLocked(
	seq uint64,
	identity rootpublication.StableIdentity,
	fileSize int64,
	modTime time.Time,
	logicalSize int64,
	fixed bool,
	emptyFixed bool,
) {
	if j == nil || !j.activeSummary.inProcess || !rootpublication.SamePhysicalIdentity(identity, identity) || (j.writer != nil && j.writer.cipher != nil) {
		return
	}
	frames := j.activeSummary.frames
	typed := frames > 0
	isEmptyFixed := fixed && !typed && emptyFixed && logicalSize == 0
	summary := SealedCommandWALSegmentSummary{
		Lane:           j.lane,
		SegmentSeq:     seq,
		Identity:       identity,
		FileSize:       fileSize,
		ModTime:        modTime,
		MinLSN:         j.activeSummary.minLSN,
		MaxLSN:         j.activeSummary.maxLSN,
		Frames:         frames,
		LogicalSize:    logicalSize,
		ScannedBytes:   logicalSize,
		ContiguousLSNs: j.activeSummary.contiguousLSNs,
		Typed:          typed,
		EmptyFixed:     isEmptyFixed,
		Fixed:          fixed,
	}
	j.sealedSummaries.put(summary)
}
