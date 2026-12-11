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
		if i < len(s.ranges) && lsn < math.MaxUint64 && lsn+1 == s.ranges[i].first {
			if len(s.ranges) <= 64 {
				s.ranges[i-1].last = s.ranges[i].last
				s.ranges = append(s.ranges[:i], s.ranges[i+1:]...)
				s.count++
				return true
			}
		} else {
			s.ranges[i-1].last = lsn
			s.count++
			return true
		}
	}
	if i < len(s.ranges) && lsn < math.MaxUint64 && lsn+1 == s.ranges[i].first {
		if i == 0 || s.ranges[i-1].last < lsn-1 {
			s.ranges[i].first = lsn
			s.count++
			return true
		}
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
	if len(other.ranges) > 0 {
		if len(s.ranges) == 0 || len(other.ranges) == 1 {
			for _, r := range other.ranges {
				lo, hi, keep := clampLSNRange(r, floor, maxLSN)
				if !keep {
					continue
				}
				if dup, added := s.addRange(lo, hi); !added {
					return dup, false
				}
			}
		} else {
			if dup, mergedOK := s.mergeRangesLinear(other.ranges, floor, maxLSN); !mergedOK {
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

func clampLSNRange(r commandWALSeenLSNRange, floor, maxLSN uint64) (lo, hi uint64, keep bool) {
	lo, hi = r.first, r.last
	if floor != 0 && lo <= floor {
		if floor == math.MaxUint64 {
			return 0, 0, false
		}
		lo = floor + 1
	}
	if maxLSN != 0 && hi > maxLSN {
		hi = maxLSN
	}
	return lo, hi, lo <= hi
}

// mergeRangesLinear merges two sorted, disjoint interval slices in O(N+M) time
// without quadratic slice shifts, rejecting any overlap with s.ranges or
// s.singles before mutating s.
func (s *commandWALSeenLSNSet) mergeRangesLinear(other []commandWALSeenLSNRange, floor, maxLSN uint64) (dupLSN uint64, ok bool) {
	// Check every existing single against the filtered incoming ranges via
	// binary search in O(|s.singles| * log |other|) before allocating/mutating.
	if len(s.singles) > 0 {
		for lsn := range s.singles {
			if (floor != 0 && lsn <= floor) || (maxLSN != 0 && lsn > maxLSN) {
				continue
			}
			idx := sort.Search(len(other), func(k int) bool {
				return other[k].last >= lsn
			})
			if idx < len(other) && other[idx].first <= lsn {
				return lsn, false
			}
		}
	}
	// Fast path: when every surviving incoming range starts strictly after the
	// current tail of s.ranges (e.g. successive segments from the same lane),
	// append in place in O(|other|) without rebuilding the accumulated slice.
	j := 0
	var firstOther commandWALSeenLSNRange
	hasOther := false
	for j < len(other) {
		lo, hi, keep := clampLSNRange(other[j], floor, maxLSN)
		if keep {
			firstOther = commandWALSeenLSNRange{first: lo, last: hi}
			hasOther = true
			break
		}
		j++
	}
	if !hasOther {
		return 0, true
	}
	if len(s.ranges) > 0 && firstOther.first > s.ranges[len(s.ranges)-1].last {
		var addedCount uint64
		appendTail := func(r commandWALSeenLSNRange) {
			last := &s.ranges[len(s.ranges)-1]
			if last.last < math.MaxUint64 && last.last+1 == r.first {
				last.last = r.last
			} else {
				s.ranges = append(s.ranges, r)
			}
			addedCount += r.last - r.first + 1
		}
		appendTail(firstOther)
		for k := j + 1; k < len(other); k++ {
			lo, hi, keep := clampLSNRange(other[k], floor, maxLSN)
			if !keep {
				continue
			}
			appendTail(commandWALSeenLSNRange{first: lo, last: hi})
		}
		s.count += addedCount
		return 0, true
	}

	merged := make([]commandWALSeenLSNRange, 0, len(s.ranges)+len(other)-j)
	var addedCount uint64
	appendNext := func(r commandWALSeenLSNRange) (uint64, bool) {
		if len(merged) == 0 {
			merged = append(merged, r)
			return 0, true
		}
		last := &merged[len(merged)-1]
		if r.first <= last.last {
			return r.first, false
		}
		if last.last < math.MaxUint64 && last.last+1 == r.first {
			last.last = r.last
			return 0, true
		}
		merged = append(merged, r)
		return 0, true
	}

	i := 0
	for i < len(s.ranges) || j < len(other) {
		var nextOther commandWALSeenLSNRange
		hasNextOther := false
		for j < len(other) {
			lo, hi, keep := clampLSNRange(other[j], floor, maxLSN)
			if keep {
				nextOther = commandWALSeenLSNRange{first: lo, last: hi}
				hasNextOther = true
				break
			}
			j++
		}
		if i < len(s.ranges) && (!hasNextOther || s.ranges[i].first <= nextOther.first) {
			if dup, ok := appendNext(s.ranges[i]); !ok {
				return dup, false
			}
			i++
		} else if hasNextOther {
			if dup, ok := appendNext(nextOther); !ok {
				return dup, false
			}
			addedCount += nextOther.last - nextOther.first + 1
			j++
		}
	}
	s.ranges = merged
	s.count += addedCount
	return 0, true
}
