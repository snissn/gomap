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
			matched = matchTextV3SlopPhrase(posLists, maxSlop)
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

func matchTextV3SlopPhrase(posLists [][]uint32, maxSlop int) bool {
	if len(posLists) == 0 || len(posLists[0]) == 0 {
		return false
	}
	for _, start := range posLists[0] {
		if matchTextV3SlopFrom(posLists, 1, start, 0, maxSlop) {
			return true
		}
	}
	return false
}

func matchTextV3SlopFrom(posLists [][]uint32, termIdx int, prev uint32, usedSlop, maxSlop int) bool {
	if termIdx >= len(posLists) {
		return true
	}
	list := posLists[termIdx]
	if len(list) == 0 || prev == ^uint32(0) {
		return false
	}
	minPos := prev + 1
	// Binary search for first position >= minPos.
	lo := sort.Search(len(list), func(i int) bool {
		return list[i] >= minPos
	})
	for i := lo; i < len(list); i++ {
		pos := list[i]
		gap := uint64(pos - prev - 1)
		if gap > uint64(maxSlop-usedSlop) {
			// Positions are sorted ascending; later positions only increase gap.
			break
		}
		if matchTextV3SlopFrom(posLists, termIdx+1, pos, usedSlop+int(gap), maxSlop) {
			return true
		}
	}
	return false
}
