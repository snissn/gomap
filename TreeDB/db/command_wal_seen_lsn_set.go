package db

import (
	"math"
	"sort"
)

// commandWALSeenLSNRange represents an inclusive, contiguous run of observed
// command WAL LSNs [first, last] where first > 0 and first <= last.
type commandWALSeenLSNRange struct {
	first uint64
	last  uint64
}

// commandWALSeenLSNSet tracks distinct LSNs observed across one or more command
// WAL segments. Contiguous runs (the common case for single-lane fixed WALs and
// sequential segments) are stored as sorted, disjoint, coalesced intervals in
// ranges, avoiding large map[uint64]struct{} allocations during checkpoint
// cleanup scans. Non-adjacent isolated LSNs spill lazily into singles.
//
// Invariant: ranges and singles are strictly disjoint, ranges are sorted by
// first with ranges[k].last < ranges[k+1].first, and count equals the exact
// cardinality of ranges ∪ singles.
type commandWALSeenLSNSet struct {
	ranges  []commandWALSeenLSNRange
	singles map[uint64]struct{}
	count   uint64
}

func (s *commandWALSeenLSNSet) len() uint64 {
	if s == nil {
		return 0
	}
	return s.count
}

func (s *commandWALSeenLSNSet) addSingle(lsn uint64) bool {
	i := sort.Search(len(s.ranges), func(idx int) bool {
		return s.ranges[idx].last >= lsn
	})
	if i < len(s.ranges) && s.ranges[i].first <= lsn {
		return false
	}
	if _, dup := s.singles[lsn]; dup {
		return false
	}
	if i > 0 && s.ranges[i-1].last < math.MaxUint64 && s.ranges[i-1].last+1 == lsn {
		s.ranges[i-1].last = lsn
		if i < len(s.ranges) && s.ranges[i-1].last < math.MaxUint64 && s.ranges[i-1].last+1 == s.ranges[i].first {
			s.ranges[i-1].last = s.ranges[i].last
			s.ranges = append(s.ranges[:i], s.ranges[i+1:]...)
		}
		s.count++
		return true
	}
	if i < len(s.ranges) && lsn < math.MaxUint64 && lsn+1 == s.ranges[i].first {
		s.ranges[i].first = lsn
		s.count++
		return true
	}
	if len(s.ranges) == 0 && len(s.singles) == 0 {
		s.ranges = append(s.ranges, commandWALSeenLSNRange{first: lsn, last: lsn})
		s.count++
		return true
	}
	if s.singles == nil {
		s.singles = make(map[uint64]struct{})
	}
	s.singles[lsn] = struct{}{}
	s.count++
	return true
}

func (s *commandWALSeenLSNSet) addRange(first, last uint64) (dupLSN uint64, ok bool) {
	if first == last {
		if !s.addSingle(first) {
			return first, false
		}
		return 0, true
	}
	i := sort.Search(len(s.ranges), func(idx int) bool {
		return s.ranges[idx].last >= first
	})
	if i < len(s.ranges) && s.ranges[i].first <= last {
		if first >= s.ranges[i].first {
			return first, false
		}
		return s.ranges[i].first, false
	}
	if len(s.singles) > 0 {
		span := last - first + 1
		if uint64(len(s.singles)) <= span {
			for lsn := range s.singles {
				if lsn >= first && lsn <= last {
					return lsn, false
				}
			}
		} else {
			for lsn := first; ; lsn++ {
				if _, dup := s.singles[lsn]; dup {
					return lsn, false
				}
				if lsn == last {
					break
				}
			}
		}
	}
	mergeLeft := i > 0 && s.ranges[i-1].last < math.MaxUint64 && s.ranges[i-1].last+1 == first
	mergeRight := i < len(s.ranges) && last < math.MaxUint64 && last+1 == s.ranges[i].first
	switch {
	case mergeLeft && mergeRight:
		s.ranges[i-1].last = s.ranges[i].last
		s.ranges = append(s.ranges[:i], s.ranges[i+1:]...)
	case mergeLeft:
		s.ranges[i-1].last = last
	case mergeRight:
		s.ranges[i].first = first
	default:
		s.ranges = append(s.ranges, commandWALSeenLSNRange{})
		copy(s.ranges[i+1:], s.ranges[i:])
		s.ranges[i] = commandWALSeenLSNRange{first: first, last: last}
	}
	s.count += last - first + 1
	return 0, true
}

func (s *commandWALSeenLSNSet) mergeFiltered(other *commandWALSeenLSNSet, floor, maxLSN uint64) (dupLSN uint64, ok bool) {
	if other == nil || other.count == 0 {
		return 0, true
	}
	for _, r := range other.ranges {
		lo, hi := r.first, r.last
		if floor != 0 && lo <= floor {
			if floor == math.MaxUint64 {
				continue
			}
			lo = floor + 1
		}
		if maxLSN != 0 && hi > maxLSN {
			hi = maxLSN
		}
		if lo <= hi {
			if dup, added := s.addRange(lo, hi); !added {
				return dup, false
			}
		}
	}
	for lsn := range other.singles {
		if (floor == 0 || lsn > floor) && (maxLSN == 0 || lsn <= maxLSN) {
			if !s.addSingle(lsn) {
				return lsn, false
			}
		}
	}
	return 0, true
}
