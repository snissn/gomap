package collections

import (
	"bytes"
	"sort"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

// TextSearchFuzzyMode controls bounded lexicon-B-tree fuzzy query expansion on
// text-v2 indexes. Fuzzy expansion uses TreeDB's existing sorted text-v2-terms
// lexicon with zero extra index storage and is automatically disabled for
// structured Phrase queries.
type TextSearchFuzzyMode string

const (
	// TextSearchFuzzyOff disables fuzzy query expansion (default for API parity).
	TextSearchFuzzyOff TextSearchFuzzyMode = ""
	// TextSearchFuzzyAuto expands out-of-vocabulary (df == 0) query terms of
	// length >= 4 via bounded prefix/transposition/deletion seeks on the sorted
	// text-v2-terms B-tree scored by restricted Damerau-Levenshtein distance.
	TextSearchFuzzyAuto TextSearchFuzzyMode = "auto"
	// TextSearchFuzzyVariants expands both OOV terms (same as auto) and
	// in-vocabulary terms of length >= 4 to edit-distance-1 prefix neighbors
	// (e.g. "color" <-> "colour", "analyze" <-> "analyse", "center" <-> "centre")
	// with a discounted BM25F term weight so exact matches always rank higher.
	TextSearchFuzzyVariants TextSearchFuzzyMode = "variants"
)

const (
	textV2FuzzyMaxLexiconKeysPerSeek = 256
	textV2FuzzyMaxExpansionsPerTerm  = 3
	textV2FuzzyOOVWeightDist1        = 0.60
	textV2FuzzyOOVWeightDist2        = 0.30
	textV2FuzzyVariantWeightDist1    = 0.40
)

func normalizeTextSearchFuzzyMode(mode TextSearchFuzzyMode) (TextSearchFuzzyMode, error) {
	switch mode {
	case "", "off":
		return TextSearchFuzzyOff, nil
	case TextSearchFuzzyAuto:
		return TextSearchFuzzyAuto, nil
	case TextSearchFuzzyVariants:
		return TextSearchFuzzyVariants, nil
	default:
		return "", ErrTextIndexUnavailable
	}
}

type textV2FuzzyCandidate struct {
	term         string
	stats        textV2TermStatsValue
	dist         int
	sharedPrefix int
}

// damerauLevenshteinBounded computes the restricted Damerau-Levenshtein
// (Optimal String Alignment) distance between ASCII/UTF-8 byte slices a and b,
// returning maxDist+1 early if the distance exceeds maxDist.
func damerauLevenshteinBounded(a, b string, maxDist int) int {
	if a == b {
		return 0
	}
	la, lb := len(a), len(b)
	diff := la - lb
	if diff < 0 {
		diff = -diff
	}
	if diff > maxDist {
		return maxDist + 1
	}
	if la == 0 {
		return lb
	}
	if lb == 0 {
		return la
	}
	// Stack-allocated rows for typical terms (<= 64 bytes); heap fallback for longer tokens.
	var stackBuf [3 * 65]int
	var prev2, prev1, curr []int
	cols := lb + 1
	if cols <= 65 {
		prev2 = stackBuf[0:cols]
		prev1 = stackBuf[cols : 2*cols]
		curr = stackBuf[2*cols : 3*cols]
	} else {
		buf := make([]int, 3*cols)
		prev2 = buf[0:cols]
		prev1 = buf[cols : 2*cols]
		curr = buf[2*cols : 3*cols]
	}
	for j := 0; j <= lb; j++ {
		prev1[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		rowMin := curr[0]
		ai := a[i-1]
		for j := 1; j <= lb; j++ {
			cost := 1
			if ai == b[j-1] {
				cost = 0
			}
			d := prev1[j] + 1 // deletion
			if ins := curr[j-1] + 1; ins < d {
				d = ins
			}
			if sub := prev1[j-1] + cost; sub < d {
				d = sub
			}
			if i > 1 && j > 1 && ai == b[j-2] && a[i-2] == b[j-1] {
				if trans := prev2[j-2] + 1; trans < d {
					d = trans
				}
			}
			curr[j] = d
			if d < rowMin {
				rowMin = d
			}
		}
		if rowMin > maxDist {
			return maxDist + 1
		}
		prev2, prev1, curr = prev1, curr, prev2
	}
	return prev1[lb]
}

func sharedPrefixLen(a, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// expandTextV2FuzzyTerms expands query terms using bounded range seeks on the
// sorted text-v2-terms B-tree. Existing exact terms retain weight 1.0; fuzzy
// expansions receive discounted weights so exact hits always outrank fuzzy ones.
func expandTextV2FuzzyTerms(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	ctx *textV2SearchContext,
	terms []string,
	mode TextSearchFuzzyMode,
) ([]string, error) {
	if mode == TextSearchFuzzyOff || len(terms) == 0 || ctx == nil || ctx.corpus.DocumentCount == 0 {
		return terms, nil
	}
	existing := make(map[string]struct{}, len(terms)*2)
	for _, t := range terms {
		existing[t] = struct{}{}
	}
	expanded := append([]string(nil), terms...)
	for _, q := range terms {
		if len(q) < 4 {
			continue
		}
		qStats := ctx.termStats[q]
		isOOV := qStats.DocumentFrequency == 0
		if !isOOV && mode != TextSearchFuzzyVariants {
			continue
		}

		var prefixes []string
		maxDist := 1
		if isOOV {
			if len(q) >= 7 {
				maxDist = 2
				// Because text-v2-terms keys are length-prefixed ([ver, kind, uvarint(len), term...]),
				// a 1-byte prefix seek for exact length l >= 5 is extremely narrow and catches
				// every edit anywhere in positions 1..len-1 (e.g. "hemoglobin" <-> "haemoglobin").
				prefixes = appendUniqueString(prefixes, q[:1])
				prefixes = appendUniqueString(prefixes, q[1:3])
			} else {
				// 4 narrow B-tree seeks catch edits at index >= 2, 1st-char deletion,
				// 1st-2-char transposition ("oclor" -> "color"), and 2nd-char deletion.
				prefixes = appendUniqueString(prefixes, q[:2])
				prefixes = appendUniqueString(prefixes, q[1:3])
				if q[0] != q[1] {
					prefixes = appendUniqueString(prefixes, string([]byte{q[1], q[0]}))
				}
				prefixes = appendUniqueString(prefixes, string([]byte{q[0], q[2]}))
			}
		} else {
			// In-vocabulary variant mode: single 3-char prefix seek for edit-distance-1
			// spelling variants (e.g. "color" <-> "colour", "analyze" <-> "analyse").
			prefixes = []string{q[:3]}
			maxDist = 1
		}

		cands, err := scanTextV2FuzzyCandidates(snap, catalog, ctx, q, prefixes, maxDist, existing)
		if err != nil {
			return nil, err
		}
		if len(cands) == 0 {
			continue
		}
		if ctx.termWeights == nil {
			ctx.termWeights = make(map[string]float64, len(cands))
		}
		for _, cand := range cands {
			if _, dup := existing[cand.term]; dup {
				continue
			}
			existing[cand.term] = struct{}{}
			ctx.termStats[cand.term] = cand.stats
			weight := textV2FuzzyVariantWeightDist1
			if isOOV {
				if cand.dist <= 1 {
					weight = textV2FuzzyOOVWeightDist1
				} else {
					weight = textV2FuzzyOOVWeightDist2
				}
			}
			ctx.termWeights[cand.term] = weight
			expanded = append(expanded, cand.term)
		}
	}
	return expanded, nil
}

func appendUniqueString(dst []string, s string) []string {
	for _, x := range dst {
		if x == s {
			return dst
		}
	}
	return append(dst, s)
}

func textV2PrefixUpperBound(prefix []byte) []byte {
	upper := append([]byte(nil), prefix...)
	for i := len(upper) - 1; i >= 0; i-- {
		if upper[i] < 0xff {
			upper[i]++
			return upper[:i+1]
		}
	}
	return nil
}

func encodeTextV2TermStatsLengthPrefixKey(termLen int, prefix string) []byte {
	out := make([]byte, 0, 2+10+len(prefix))
	out = append(out, textV2KeyVersion, textV2KeyKindTermStats)
	out = appendTextUvarint(out, uint64(termLen))
	out = append(out, prefix...)
	return out
}

func scanTextV2FuzzyCandidates(
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	ctx *textV2SearchContext,
	queryTerm string,
	prefixes []string,
	maxDist int,
	existing map[string]struct{},
) ([]textV2FuzzyCandidate, error) {
	seen := make(map[string]struct{}, 16)
	var cands []textV2FuzzyCandidate

	minLen := len(queryTerm) - maxDist
	if minLen < 2 {
		minLen = 2
	}
	maxLen := len(queryTerm) + maxDist

	for targetLen := minLen; targetLen <= maxLen; targetLen++ {
		for _, pfx := range prefixes {
			if len(pfx) > targetLen {
				continue
			}
			startKey := encodeTextV2TermStatsLengthPrefixKey(targetLen, pfx)
			endKey := textV2PrefixUpperBound(startKey)
			it, err := collectionIteratorAtCatalogRoot(snap, catalog, ctx.termsRootName, startKey, endKey, false)
			if err != nil {
				return nil, err
			}
			if it == nil {
				continue
			}
			scanned := 0
			for it.Valid() && scanned < textV2FuzzyMaxLexiconKeysPerSeek {
				if it.IsDeleted() {
					it.Next()
					continue
				}
				key := it.UnsafeKey()
				if !bytes.HasPrefix(key, startKey) {
					break
				}
				scanned++
				statsKey, err := decodeTextV2StatsKey(key)
				if err != nil || statsKey.Kind != textV2KeyKindTermStats {
					it.Next()
					continue
				}
				candTerm := statsKey.Value
				if _, skip := existing[candTerm]; skip {
					it.Next()
					continue
				}
				if _, dup := seen[candTerm]; dup {
					it.Next()
					continue
				}
				dist := damerauLevenshteinBounded(queryTerm, candTerm, maxDist)
				if dist == 0 || dist > maxDist {
					it.Next()
					continue
				}
				stats, err := decodeTextV2TermStatsValue(it.UnsafeValue())
				if err != nil {
					_ = it.Close()
					return nil, err
				}
				if stats.DocumentFrequency == 0 || stats.DocumentFrequency > ctx.corpus.DocumentCount {
					it.Next()
					continue
				}
				seen[candTerm] = struct{}{}
				cands = append(cands, textV2FuzzyCandidate{
					term:         candTerm,
					stats:        stats,
					dist:         dist,
					sharedPrefix: sharedPrefixLen(queryTerm, candTerm),
				})
				it.Next()
			}
			iterErr := it.Error()
			_ = it.Close()
			if iterErr != nil {
				return nil, iterErr
			}
		}
	}
	if len(cands) == 0 {
		return nil, nil
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].dist != cands[j].dist {
			return cands[i].dist < cands[j].dist
		}
		if cands[i].sharedPrefix != cands[j].sharedPrefix {
			return cands[i].sharedPrefix > cands[j].sharedPrefix
		}
		if cands[i].stats.DocumentFrequency != cands[j].stats.DocumentFrequency {
			return cands[i].stats.DocumentFrequency > cands[j].stats.DocumentFrequency
		}
		return cands[i].term < cands[j].term
	})
	if len(cands) > textV2FuzzyMaxExpansionsPerTerm {
		cands = cands[:textV2FuzzyMaxExpansionsPerTerm]
	}
	return cands, nil
}
