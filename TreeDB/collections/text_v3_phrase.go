package collections

import (
	"errors"
	"fmt"
	"sort"
)

// MatchPhrase finds all documents where the sequence of terms represented by
// postings/positions appears in order with at most maxSlop total intervening
// gap tokens between consecutive terms.
//
// It drives the document intersection from the rarest posting list using
// block-skipping Advance calls and only seeks positions for candidate documents
// present in every term's posting list.
func MatchPhrase(
	postings []*TextV3PostingIter,
	positions []*TextV3PositionIter,
	maxSlop int,
	onMatch func(docID uint32) bool,
) error {
	k := len(postings)
	if k == 0 {
		return nil
	}
	if len(positions) != k {
		return fmt.Errorf("collections: MatchPhrase postings len %d != positions len %d", k, len(positions))
	}
	if maxSlop < 0 {
		return fmt.Errorf("collections: MatchPhrase maxSlop %d must be non-negative", maxSlop)
	}
	if onMatch == nil {
		return errors.New("collections: MatchPhrase onMatch callback is nil")
	}
	for i := 0; i < k; i++ {
		if postings[i] == nil {
			return fmt.Errorf("collections: MatchPhrase postings[%d] is nil", i)
		}
		if k > 1 && positions[i] == nil {
			return fmt.Errorf("collections: MatchPhrase positions[%d] is nil", i)
		}
	}

	// Single-term phrase: every doc in postings[0] matches.
	if k == 1 {
		for {
			docID, ok := postings[0].Next()
			if !ok {
				return postings[0].Err()
			}
			if !onMatch(docID) {
				return nil
			}
		}
	}

	// Order posting iterators by ascending DocCount so the rarest term drives
	// the intersection and skips blocks in denser terms.
	order := make([]int, k)
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		return postings[order[i]].DocCount() < postings[order[j]].DocCount()
	})

	// Detect if any caller passed the same *TextV3PositionIter pointer twice
	// (e.g. repeated term in phrase) so we can copy its slice safely.
	aliasedPos := false
	for i := 0; i < k && !aliasedPos; i++ {
		for j := i + 1; j < k; j++ {
			if positions[i] == positions[j] {
				aliasedPos = true
				break
			}
		}
	}

	posLists := make([][]uint32, k)
	var aliasCopies [][]uint32
	if aliasedPos {
		aliasCopies = make([][]uint32, k)
	}
	exactIdx := make([]int, k)

	driver := postings[order[0]]
	target, ok := driver.Next()
	if !ok {
		return driver.Err()
	}

	for {
		matchedAll := true
		for oi := 1; oi < k; oi++ {
			it := postings[order[oi]]
			doc, ok := it.Advance(target)
			if !ok {
				return it.Err()
			}
			if doc > target {
				target = doc
				matchedAll = false
				break
			}
		}
		if !matchedAll {
			nextDoc, ok := driver.Advance(target)
			if !ok {
				return driver.Err()
			}
			target = nextDoc
			continue
		}

		// All posting iterators are aligned on docID == target.
		for i := 0; i < k; i++ {
			p, err := positions[i].SeekDoc(postings[i].DocIndex())
			if err != nil {
				return err
			}
			if aliasedPos {
				aliasCopies[i] = append(aliasCopies[i][:0], p...)
				posLists[i] = aliasCopies[i]
			} else {
				posLists[i] = p
			}
		}

		var matched bool
		if maxSlop == 0 {
			matched = matchTextV3ExactPhrase(posLists, exactIdx)
		} else {
			matched = matchTextV3SlopPhrase(posLists, maxSlop, exactIdx)
		}
		if matched {
			if !onMatch(target) {
				return nil
			}
		}

		nextDoc, ok := driver.Next()
		if !ok {
			return driver.Err()
		}
		target = nextDoc
	}
}

func matchTextV3ExactPhrase(posLists [][]uint32, idx []int) bool {
	k := len(posLists)
	for i := 0; i < k; i++ {
		if len(posLists[i]) == 0 {
			return false
		}
		idx[i] = 0
	}
	for _, start := range posLists[0] {
		ok := true
		for i := 1; i < k; i++ {
			if uint64(start)+uint64(i) > uint64(^uint32(0)) {
				return false
			}
			want := start + uint32(i)
			list := posLists[i]
			j := idx[i]
			for j < len(list) && list[j] < want {
				j++
			}
			idx[i] = j
			if j >= len(list) {
				return false
			}
			if list[j] != want {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// matchTextV3SlopPhrase checks whether there exist strictly increasing positions
// p_0 < p_1 < ... < p_{k-1} (with p_i in posLists[i]) such that the total
// intervening gap sum_{i=1..k-1} (p_i - p_{i-1} - 1) <= maxSlop.
//
// Because the sum telescopes to p_{k-1} - p_0 - (k - 1), for any fixed p_0,
// greedily picking the earliest p_i > p_{i-1} at every step minimizes p_{k-1}
// and is globally optimal. Moreover, as p_0 advances through sorted posLists[0],
// each earliest successor index idx[i] moves monotonically forward, giving
// O(sum len(posLists[i])) worst-case time with zero backtracking.
func matchTextV3SlopPhrase(posLists [][]uint32, maxSlop int, idx []int) bool {
	k := len(posLists)
	if k == 0 {
		return false
	}
	for i := 0; i < k; i++ {
		if len(posLists[i]) == 0 {
			return false
		}
		idx[i] = 0
	}
	if k == 1 {
		return true
	}
	maxSpan := uint64(k-1) + uint64(maxSlop)
	for _, start := range posLists[0] {
		prev := start
		for i := 1; i < k; i++ {
			if prev == ^uint32(0) {
				return false
			}
			minPos := prev + 1
			list := posLists[i]
			j := idx[i]
			for j < len(list) && list[j] < minPos {
				j++
			}
			idx[i] = j
			if j >= len(list) {
				return false
			}
			prev = list[j]
		}
		if uint64(prev-start) <= maxSpan {
			return true
		}
	}
	return false
}

// matchTextV3PosPair checks whether there exist positions a in posLo and b in
// posHi such that delta <= b - a <= delta + maxSlop (exact b == a + delta when
// maxSlop == 0). Both posLo and posHi must be sorted ascending.
func matchTextV3PosPair(posLo, posHi []uint32, delta uint32, maxSlop int) bool {
	if len(posLo) == 0 || len(posHi) == 0 {
		return false
	}
	nHi := len(posHi)
	j := 0
	if maxSlop == 0 {
		delta64 := uint64(delta)
		for _, a := range posLo {
			want := uint64(a) + delta64
			if want > uint64(^uint32(0)) {
				return false
			}
			want32 := uint32(want)
			for j < nHi && posHi[j] < want32 {
				j++
			}
			if j >= nHi {
				return false
			}
			if posHi[j] == want32 {
				return true
			}
		}
		return false
	}
	delta64 := uint64(delta)
	maxDelta64 := delta64 + uint64(maxSlop)
	for _, a := range posLo {
		minB := uint64(a) + delta64
		if minB > uint64(^uint32(0)) {
			return false
		}
		maxB := uint64(a) + maxDelta64
		for j < nHi && uint64(posHi[j]) < minB {
			j++
		}
		if j >= nHi {
			return false
		}
		if uint64(posHi[j]) <= maxB {
			return true
		}
	}
	return false
}
