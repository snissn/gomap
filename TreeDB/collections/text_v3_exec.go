package collections

import (
	"errors"
	"fmt"
	"math/bits"
	"regexp"
	"regexp/syntax"
	"slices"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"
)

const (
	// textV3BitsetMaxDocs is the maximum document ID supported by the dense
	// bitset materialization path (16M docs = 2 MiB bitset).
	textV3BitsetMaxDocs = 16 << 20
	// textV3SmallGroupArrayLen is the fast-path flat counter array size used by
	// GroupByCount for low-cardinality dictionary IDs (e.g. Severity, Scope).
	textV3SmallGroupArrayLen = 256
)

// TextV3Expr is a composable boolean, phrase, or lexicon-expansion predicate
// evaluated over a TextV3Reader.
type TextV3Expr interface {
	textV3Expr()
}

type textV3TermExpr struct {
	term string
}

func (textV3TermExpr) textV3Expr() {}

// TextV3Term matches documents containing the exact indexed token term.
func TextV3Term(term string) TextV3Expr {
	return textV3TermExpr{term: term}
}

type textV3AndExpr struct {
	children []TextV3Expr
}

func (textV3AndExpr) textV3Expr() {}

// TextV3And matches documents satisfying every child expression.
func TextV3And(children ...TextV3Expr) TextV3Expr {
	return textV3AndExpr{children: children}
}

type textV3OrExpr struct {
	children []TextV3Expr
}

func (textV3OrExpr) textV3Expr() {}

// TextV3Or matches documents satisfying at least one child expression.
func TextV3Or(children ...TextV3Expr) TextV3Expr {
	return textV3OrExpr{children: children}
}

type textV3NotExpr struct {
	include TextV3Expr
	exclude TextV3Expr
}

func (textV3NotExpr) textV3Expr() {}

// TextV3Not matches documents matching include that do not match exclude
// (set difference: include AND NOT exclude).
func TextV3Not(include TextV3Expr, exclude TextV3Expr) TextV3Expr {
	return textV3NotExpr{include: include, exclude: exclude}
}

type textV3MinMatchExpr struct {
	minMatch int
	children []TextV3Expr
}

func (textV3MinMatchExpr) textV3Expr() {}

// TextV3MinMatch matches documents satisfying at least minMatch of children.
func TextV3MinMatch(minMatch int, children ...TextV3Expr) TextV3Expr {
	return textV3MinMatchExpr{minMatch: minMatch, children: children}
}

type textV3PhraseExpr struct {
	terms []string
	slop  int
}

func (textV3PhraseExpr) textV3Expr() {}

// TextV3Phrase matches documents where terms appear in order with at most slop
// total intervening gap tokens between consecutive terms.
func TextV3Phrase(terms []string, slop int) TextV3Expr {
	return textV3PhraseExpr{terms: terms, slop: slop}
}

type textV3PrefixExpr struct {
	prefix string
}

func (textV3PrefixExpr) textV3Expr() {}

// TextV3Prefix expands via ScanLexiconPrefix(prefix) into a union of matching terms.
func TextV3Prefix(prefix string) TextV3Expr {
	return textV3PrefixExpr{prefix: prefix}
}

type textV3RegexpExpr struct {
	pattern string
}

func (textV3RegexpExpr) textV3Expr() {}

// TextV3Regexp matches tokens satisfying the whole-token regular expression
// ^(?:pattern)$. When the pattern has a literal prefix, it seeks via
// ScanLexiconPrefix instead of scanning the entire lexicon.
func TextV3Regexp(pattern string) TextV3Expr {
	return textV3RegexpExpr{pattern: pattern}
}

type textV3SuffixExpr struct {
	suffix string
}

func (textV3SuffixExpr) textV3Expr() {}

// TextV3Suffix expands via ScanLexiconAll matching tokens with the given suffix.
func TextV3Suffix(suffix string) TextV3Expr {
	return textV3SuffixExpr{suffix: suffix}
}

type textV3InfixExpr struct {
	substr string
}

func (textV3InfixExpr) textV3Expr() {}

// TextV3Infix expands via ScanLexiconAll matching tokens containing substr.
func TextV3Infix(substr string) TextV3Expr {
	return textV3InfixExpr{substr: substr}
}

type textV3MatchAllExpr struct{}

func (textV3MatchAllExpr) textV3Expr() {}

// TextV3MatchAll matches all document IDs in [0, reader.DocCount()).
func TextV3MatchAll() TextV3Expr {
	return textV3MatchAllExpr{}
}

// TextV3DocFilter is a scalar row-filter predicate evaluated per candidate docID.
// Returning true keeps the document; returning false filters it out.
type TextV3DocFilter func(docID uint32) bool

// TextV3GroupKeyFn maps a matching docID to a dictionary-encoded uint32 group key.
// If ok is false, the document is skipped from aggregation.
type TextV3GroupKeyFn func(docID uint32) (keyID uint32, ok bool)

// TextV3ExecOptions configures optional docID range pruning and scalar row filtering.
type TextV3ExecOptions struct {
	// MinDoc is the inclusive lower bound on docID (default 0).
	MinDoc uint32
	// MaxDoc is the exclusive upper bound on docID. When both MaxDoc == 0 and
	// HasMaxDoc == false, no upper bound is applied beyond the index contents.
	MaxDoc    uint32
	HasMaxDoc bool
	// Filter is an optional scalar predicate applied to each matching docID.
	Filter TextV3DocFilter
}

func (o TextV3ExecOptions) hasUpperBound() bool {
	return o.HasMaxDoc || o.MaxDoc > 0
}

func (o TextV3ExecOptions) isUnbounded() bool {
	return o.MinDoc == 0 && !o.hasUpperBound() && o.Filter == nil
}

func (o TextV3ExecOptions) isEmptyRange() bool {
	return o.hasUpperBound() && o.MinDoc >= o.MaxDoc
}

// TextV3ScoredDoc holds a matched document ID and its sort score (e.g. timestamp).
type TextV3ScoredDoc struct {
	DocID uint32
	Score int64
}

// TextV3SortedSlice describes a contiguous docID range [MinDoc, MaxDoc) within
// which the caller's scoreFn is monotonically non-increasing (e.g. a single
// ServiceName partition in a split sorted by (ServiceName, Timestamp DESC)).
type TextV3SortedSlice struct {
	MinDoc      uint32
	MaxDoc      uint32
	MaxScore    int64
	HasMaxScore bool
}

// Count returns the exact number of documents matching expr.
//
// For a single TextV3Term (or 1-term phrase or 1-term lexicon expansion), Count
// returns info.DocFreq directly from the lexicon with 0 posting reads.
// For TextV3MatchAll, Count returns reader.DocCount() with 0 posting reads.
func (r *TextV3Reader) Count(expr TextV3Expr) (uint64, error) {
	return r.CountWithOptions(expr, TextV3ExecOptions{})
}

// CountWithOptions returns the exact number of documents matching expr subject
// to opts (docID range pruning and/or scalar row filter).
func (r *TextV3Reader) CountWithOptions(expr TextV3Expr, opts TextV3ExecOptions) (uint64, error) {
	if r == nil {
		return 0, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if expr == nil || opts.isEmptyRange() {
		return 0, nil
	}

	plan, err := r.planExpr(expr)
	if err != nil {
		return 0, err
	}

	// O(1) metadata-only fast paths (0 posting reads).
	switch plan.kind {
	case textV3PlanEmpty:
		return 0, nil
	case textV3PlanMatchAll:
		if opts.Filter == nil {
			lo := opts.MinDoc
			hi := r.DocCount()
			if opts.hasUpperBound() && opts.MaxDoc < hi {
				hi = opts.MaxDoc
			}
			if lo >= hi {
				return 0, nil
			}
			return uint64(hi - lo), nil
		}
	case textV3PlanTerm:
		if opts.isUnbounded() {
			return uint64(plan.term.DocFreq), nil
		}
	}

	// Fast path for standalone Phrase: postings-first intersection + progressive
	// rarest-pair-first position pruning.
	if plan.kind == textV3PlanPhrase {
		var count uint64
		filter := opts.Filter
		err := r.execPhraseDirectRange(plan, opts.MinDoc, opts.MaxDoc, opts.hasUpperBound(), func(docID uint32) bool {
			if filter != nil && !filter(docID) {
				return true
			}
			count++
			return true
		})
		return count, err
	}

	// Fast path for AND(Phrase, Term...): fetch all postings in 1 parallel batch
	// and intersect sibling AND terms BEFORE reading any positions.
	if plan.kind == textV3PlanAnd {
		if phrase, andTerms, ok := extractPhraseAndTerms(plan); ok {
			var count uint64
			filter := opts.Filter
			err := r.execPhraseAndTermsRange(phrase, andTerms, opts.MinDoc, opts.MaxDoc, opts.hasUpperBound(), func(docID uint32) bool {
				if filter != nil && !filter(docID) {
					return true
				}
				count++
				return true
			})
			return count, err
		}
	}

	// Fast count paths when no scalar filter is active.
	if opts.Filter == nil {
		switch plan.kind {
		case textV3PlanNot:
			if plan.include.kind == textV3PlanMatchAll && plan.exclude.kind == textV3PlanTerm && opts.isUnbounded() {
				return uint64(r.docCount - plan.exclude.term.DocFreq), nil
			}
			if r.docCount > 0 && r.docCount <= textV3BitsetMaxDocs {
				return r.countNotBitset(plan, opts)
			}

		case textV3PlanOr:
			if r.docCount > 0 && r.docCount <= textV3BitsetMaxDocs {
				if phrase, orTerms, ok := extractPhraseOrTerms(plan); ok {
					return r.countPhraseOrTerms(phrase, orTerms, opts)
				}
			}
			if r.canUseBitsetForOr(plan, false) {
				bs, ok, err := r.buildOrBitset(plan, true)
				if err != nil {
					return 0, err
				}
				if ok {
					count := bs.countOpts(opts)
					bs.release()
					return count, nil
				}
			}
			if len(plan.terms) == 2 && len(plan.children) == 0 {
				return r.countOr2Terms(plan.terms, opts)
			}

		case textV3PlanAnd:
			if allTermPlans(plan.children) {
				return r.countAllTermAnd(plan, opts)
			}

		case textV3PlanMinMatch:
			if plan.minMatch == 2 && r.docCount > 0 && r.docCount <= textV3BitsetMaxDocs &&
				plan.cost >= uint64(r.docCount)/8 && allTermPlans(plan.children) {
				return r.countMinMatch2Bitset(plan, opts)
			}
		}
	}

	it, err := r.materializePlan(plan, false)
	if err != nil {
		return 0, err
	}

	var count uint64
	hasUpper := opts.hasUpperBound()
	maxDoc := opts.MaxDoc
	filter := opts.Filter

	var doc uint32
	var ok bool
	if opts.MinDoc > 0 {
		doc, ok = it.Advance(opts.MinDoc)
	} else {
		doc, ok = it.Next()
	}
	for ok {
		if hasUpper && doc >= maxDoc {
			break
		}
		if filter == nil || filter(doc) {
			count++
		}
		doc, ok = it.Next()
	}
	if err := it.Err(); err != nil {
		return 0, err
	}
	return count, nil
}

// ForEach invokes fn in ascending docID order for every document matching expr
// and opts. Iteration stops early when fn returns false.
func (r *TextV3Reader) ForEach(expr TextV3Expr, opts TextV3ExecOptions, fn func(docID uint32) bool) error {
	if r == nil {
		return fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if fn == nil {
		return errors.New("collections: TextV3Reader.ForEach callback is nil")
	}
	if expr == nil || opts.isEmptyRange() {
		return nil
	}

	plan, err := r.planExpr(expr)
	if err != nil {
		return err
	}
	if plan.kind == textV3PlanEmpty {
		return nil
	}

	// Route standalone phrases through materializePlan (streaming textV3PhraseIter
	// with 2-stage progressive rarest-pair lazy position loading) so callers that
	// return false early stop immediately without buffering all candidate docs.
	it, err := r.materializePlan(plan, false)
	if err != nil {
		return err
	}

	hasUpper := opts.hasUpperBound()
	maxDoc := opts.MaxDoc
	filter := opts.Filter

	var doc uint32
	var ok bool
	if opts.MinDoc > 0 {
		doc, ok = it.Advance(opts.MinDoc)
	} else {
		doc, ok = it.Next()
	}
	for ok {
		if hasUpper && doc >= maxDoc {
			break
		}
		if filter == nil || filter(doc) {
			if !fn(doc) {
				return nil
			}
		}
		doc, ok = it.Next()
	}
	return it.Err()
}

// GroupByCount aggregates exact per-group document counts for all documents
// matching expr and opts, using keyFn to map each matched docID to a uint32
// group key ID (e.g. dictionary-encoded SeverityText, ScopeName, minute bucket,
// or packed 2-key ID) with zero string allocations in the hot loop.
func (r *TextV3Reader) GroupByCount(expr TextV3Expr, opts TextV3ExecOptions, keyFn TextV3GroupKeyFn) (map[uint32]uint64, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if keyFn == nil {
		return nil, errors.New("collections: TextV3Reader.GroupByCount keyFn is nil")
	}
	out := make(map[uint32]uint64)
	if expr == nil || opts.isEmptyRange() {
		return out, nil
	}

	var small [textV3SmallGroupArrayLen]uint64
	smallUsed := false

	err := r.ForEach(expr, opts, func(docID uint32) bool {
		keyID, ok := keyFn(docID)
		if !ok {
			return true
		}
		if keyID < textV3SmallGroupArrayLen {
			small[keyID]++
			smallUsed = true
		} else {
			out[keyID]++
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	if smallUsed {
		for k, cnt := range small {
			if cnt > 0 {
				out[uint32(k)] = cnt
			}
		}
	}
	return out, nil
}

// GroupByCountDense aggregates exact per-group document counts into a flat
// []uint64 slice of length numBuckets. Any keyID >= uint32(numBuckets) is
// ignored. This avoids all map hashing in the hot loop when the group key
// cardinality is bounded.
func (r *TextV3Reader) GroupByCountDense(expr TextV3Expr, opts TextV3ExecOptions, numBuckets int, keyFn TextV3GroupKeyFn) ([]uint64, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if keyFn == nil {
		return nil, errors.New("collections: TextV3Reader.GroupByCountDense keyFn is nil")
	}
	if numBuckets < 0 {
		return nil, fmt.Errorf("collections: GroupByCountDense numBuckets %d must be non-negative", numBuckets)
	}
	counts := make([]uint64, numBuckets)
	if numBuckets == 0 || expr == nil || opts.isEmptyRange() {
		return counts, nil
	}

	limit := uint32(numBuckets)
	err := r.ForEach(expr, opts, func(docID uint32) bool {
		keyID, ok := keyFn(docID)
		if ok && keyID < limit {
			counts[keyID]++
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	return counts, nil
}

// TextV3DocRun describes a contiguous run of document IDs [prevEndDoc, EndDoc)
// mapped to a single uint32 group bucket ID for GroupByCountRLE.
type TextV3DocRun struct {
	Bucket uint32
	EndDoc uint32
}

// GroupByCountDenseU8 aggregates exact per-group document counts into a flat
// []uint64 slice of length numBuckets using a dense per-doc uint8 bucket array
// covering docIDs [base, base+len(flatU8)). Documents outside [base, base+len(flatU8))
// or with bucket >= numBuckets are ignored safely.
//
// This zero-closure, zero-map fast path accumulates directly into a stack
// [256]uint64 array inside bitset and posting loops.
func (r *TextV3Reader) GroupByCountDenseU8(
	expr TextV3Expr,
	opts TextV3ExecOptions,
	numBuckets int,
	flatU8 []uint8,
	base uint32,
) ([]uint64, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if numBuckets < 0 {
		return nil, fmt.Errorf("collections: GroupByCountDenseU8 numBuckets %d must be non-negative", numBuckets)
	}
	counts := make([]uint64, numBuckets)
	if numBuckets == 0 || expr == nil || opts.isEmptyRange() || len(flatU8) == 0 {
		return counts, nil
	}

	plan, err := r.planExpr(expr)
	if err != nil {
		return nil, err
	}
	if plan.kind == textV3PlanEmpty {
		return counts, nil
	}

	lo := opts.MinDoc
	if lo < base {
		lo = base
	}
	hi := r.DocCount()
	if opts.hasUpperBound() && opts.MaxDoc < hi {
		hi = opts.MaxDoc
	}
	flatEnd := uint64(base) + uint64(len(flatU8))
	if flatEnd < uint64(hi) {
		hi = uint32(flatEnd)
	}
	if lo >= hi {
		return counts, nil
	}

	var stack [256]uint64
	filter := opts.Filter

	finish := func() ([]uint64, error) {
		n := numBuckets
		if n > len(stack) {
			n = len(stack)
		}
		copy(counts[:n], stack[:n])
		return counts, nil
	}

	switch plan.kind {
	case textV3PlanMatchAll:
		if filter == nil {
			for _, b := range flatU8[lo-base : hi-base] {
				stack[b]++
			}
		} else {
			for doc := lo; doc < hi; doc++ {
				if filter(doc) {
					stack[flatU8[doc-base]]++
				}
			}
		}
		return finish()

	case textV3PlanPhrase:
		err := r.execPhraseDirectRange(plan, lo, hi, true, func(docID uint32) bool {
			if filter == nil || filter(docID) {
				stack[flatU8[docID-base]]++
			}
			return true
		})
		if err != nil {
			return nil, err
		}
		return finish()

	case textV3PlanAnd:
		if phrase, andTerms, ok := extractPhraseAndTerms(plan); ok {
			err := r.execPhraseAndTermsRange(phrase, andTerms, lo, hi, true, func(docID uint32) bool {
				if filter == nil || filter(docID) {
					stack[flatU8[docID-base]]++
				}
				return true
			})
			if err != nil {
				return nil, err
			}
			return finish()
		}

	case textV3PlanTerm:
		pit, err := r.ReadPostings(plan.term)
		if err != nil {
			return nil, err
		}
		if err := accumPostingDenseU8(pit, lo, hi, base, flatU8, filter, &stack); err != nil {
			return nil, err
		}
		return finish()
	}

	if bs, ok, err := r.tryBuildPlanBitset(plan); err != nil {
		return nil, err
	} else if ok {
		accumBitsetDenseU8(bs.words, lo, hi, base, flatU8, filter, &stack)
		bs.release()
		return finish()
	}

	it, err := r.materializePlan(plan, false)
	if err != nil {
		return nil, err
	}
	switch v := it.(type) {
	case *textV3BitsetIter:
		accumBitsetDenseU8(v.words, lo, hi, base, flatU8, filter, &stack)
	case *textV3PostingDocIter:
		if err := accumPostingDenseU8(v.it, lo, hi, base, flatU8, filter, &stack); err != nil {
			return nil, err
		}
	case *textV3RangeIter:
		if filter == nil {
			for _, b := range flatU8[lo-base : hi-base] {
				stack[b]++
			}
		} else {
			for doc := lo; doc < hi; doc++ {
				if filter(doc) {
					stack[flatU8[doc-base]]++
				}
			}
		}
	default:
		var doc uint32
		var ok bool
		if lo > 0 {
			doc, ok = it.Advance(lo)
		} else {
			doc, ok = it.Next()
		}
		if filter == nil {
			for ok && doc < hi {
				stack[flatU8[doc-base]]++
				doc, ok = it.Next()
			}
		} else {
			for ok && doc < hi {
				if filter(doc) {
					stack[flatU8[doc-base]]++
				}
				doc, ok = it.Next()
			}
		}
		if err := it.Err(); err != nil {
			return nil, err
		}
	}
	return finish()
}

// GroupByCountDenseU8Pair aggregates exact per-(a,b) 2-key group document counts
// into a flat []uint64 slice of length nA*nB indexed by a*nB + b, using dense
// uint8 arrays flatA (covering [baseA, baseA+len(flatA))) and flatB (covering
// [baseB, baseB+len(flatB))). Documents outside either range or with a >= nA or
// b >= nB are ignored safely.
func (r *TextV3Reader) GroupByCountDenseU8Pair(
	expr TextV3Expr,
	opts TextV3ExecOptions,
	nA, nB int,
	flatA []uint8,
	baseA uint32,
	flatB []uint8,
	baseB uint32,
) ([]uint64, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if nA < 0 || nB < 0 {
		return nil, fmt.Errorf("collections: GroupByCountDenseU8Pair nA=%d nB=%d must be non-negative", nA, nB)
	}
	const maxInt = int(^uint(0) >> 1)
	if nA > 0 && nB > maxInt/nA {
		return nil, fmt.Errorf("collections: GroupByCountDenseU8Pair nA=%d * nB=%d overflows int", nA, nB)
	}
	totalBuckets := nA * nB
	counts := make([]uint64, totalBuckets)
	if totalBuckets == 0 || expr == nil || opts.isEmptyRange() || len(flatA) == 0 || len(flatB) == 0 {
		return counts, nil
	}

	plan, err := r.planExpr(expr)
	if err != nil {
		return nil, err
	}
	if plan.kind == textV3PlanEmpty {
		return counts, nil
	}

	lo := opts.MinDoc
	if lo < baseA {
		lo = baseA
	}
	if lo < baseB {
		lo = baseB
	}
	hi := r.DocCount()
	if opts.hasUpperBound() && opts.MaxDoc < hi {
		hi = opts.MaxDoc
	}
	if endA := uint64(baseA) + uint64(len(flatA)); endA < uint64(hi) {
		hi = uint32(endA)
	}
	if endB := uint64(baseB) + uint64(len(flatB)); endB < uint64(hi) {
		hi = uint32(endB)
	}
	if lo >= hi {
		return counts, nil
	}

	var stack [256]uint64
	dst := counts
	useStack := totalBuckets <= len(stack)
	if useStack {
		dst = stack[:totalBuckets]
	}
	limitA := uint32(nA)
	limitB := uint32(nB)
	filter := opts.Filter

	finish := func() ([]uint64, error) {
		if useStack {
			copy(counts, stack[:totalBuckets])
		}
		return counts, nil
	}

	switch plan.kind {
	case textV3PlanMatchAll:
		accumRangeDenseU8Pair(lo, hi, baseA, flatA, baseB, flatB, limitA, limitB, filter, dst)
		return finish()

	case textV3PlanPhrase:
		err := r.execPhraseDirectRange(plan, lo, hi, true, func(docID uint32) bool {
			if filter == nil || filter(docID) {
				a := uint32(flatA[docID-baseA])
				b := uint32(flatB[docID-baseB])
				if a < limitA && b < limitB {
					dst[a*limitB+b]++
				}
			}
			return true
		})
		if err != nil {
			return nil, err
		}
		return finish()

	case textV3PlanAnd:
		if phrase, andTerms, ok := extractPhraseAndTerms(plan); ok {
			err := r.execPhraseAndTermsRange(phrase, andTerms, lo, hi, true, func(docID uint32) bool {
				if filter == nil || filter(docID) {
					a := uint32(flatA[docID-baseA])
					b := uint32(flatB[docID-baseB])
					if a < limitA && b < limitB {
						dst[a*limitB+b]++
					}
				}
				return true
			})
			if err != nil {
				return nil, err
			}
			return finish()
		}

	case textV3PlanTerm:
		pit, err := r.ReadPostings(plan.term)
		if err != nil {
			return nil, err
		}
		if err := accumPostingDenseU8Pair(pit, lo, hi, baseA, flatA, baseB, flatB, limitA, limitB, filter, dst); err != nil {
			return nil, err
		}
		return finish()
	}

	if bs, ok, err := r.tryBuildPlanBitset(plan); err != nil {
		return nil, err
	} else if ok {
		accumBitsetDenseU8Pair(bs.words, lo, hi, baseA, flatA, baseB, flatB, limitA, limitB, filter, dst)
		bs.release()
		return finish()
	}

	it, err := r.materializePlan(plan, false)
	if err != nil {
		return nil, err
	}
	switch v := it.(type) {
	case *textV3BitsetIter:
		accumBitsetDenseU8Pair(v.words, lo, hi, baseA, flatA, baseB, flatB, limitA, limitB, filter, dst)
	case *textV3PostingDocIter:
		if err := accumPostingDenseU8Pair(v.it, lo, hi, baseA, flatA, baseB, flatB, limitA, limitB, filter, dst); err != nil {
			return nil, err
		}
	case *textV3RangeIter:
		accumRangeDenseU8Pair(lo, hi, baseA, flatA, baseB, flatB, limitA, limitB, filter, dst)
	default:
		var doc uint32
		var ok bool
		if lo > 0 {
			doc, ok = it.Advance(lo)
		} else {
			doc, ok = it.Next()
		}
		if filter == nil {
			for ok && doc < hi {
				a := uint32(flatA[doc-baseA])
				b := uint32(flatB[doc-baseB])
				if a < limitA && b < limitB {
					dst[a*limitB+b]++
				}
				doc, ok = it.Next()
			}
		} else {
			for ok && doc < hi {
				if filter(doc) {
					a := uint32(flatA[doc-baseA])
					b := uint32(flatB[doc-baseB])
					if a < limitA && b < limitB {
						dst[a*limitB+b]++
					}
				}
				doc, ok = it.Next()
			}
		}
		if err := it.Err(); err != nil {
			return nil, err
		}
	}
	return finish()
}

// GroupByCountRLE aggregates exact per-group document counts into a flat
// []uint64 slice of length numBuckets using run-length-encoded document runs.
// runs must be sorted by strictly increasing EndDoc covering [0, lastEndDoc),
// where run i covers [prevEndDoc, runs[i].EndDoc) with bucket ID runs[i].Bucket.
//
// For bitset results without a scalar filter, full 64-doc words inside a run
// are counted with bits.OnesCount64 and run boundaries use masked popcounts.
// For sorted posting iterators, a single monotonic run cursor is maintained
// with zero binary searches, zero map lookups, and zero closures.
func (r *TextV3Reader) GroupByCountRLE(
	expr TextV3Expr,
	opts TextV3ExecOptions,
	numBuckets int,
	runs []TextV3DocRun,
) ([]uint64, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if numBuckets < 0 {
		return nil, fmt.Errorf("collections: GroupByCountRLE numBuckets %d must be non-negative", numBuckets)
	}
	counts := make([]uint64, numBuckets)
	if numBuckets == 0 || len(runs) == 0 || expr == nil || opts.isEmptyRange() {
		return counts, nil
	}
	var prevEnd uint32
	for i, run := range runs {
		if run.EndDoc <= prevEnd {
			return nil, fmt.Errorf("collections: GroupByCountRLE runs[%d].EndDoc %d must be > previous EndDoc %d", i, run.EndDoc, prevEnd)
		}
		prevEnd = run.EndDoc
	}

	plan, err := r.planExpr(expr)
	if err != nil {
		return nil, err
	}
	if plan.kind == textV3PlanEmpty {
		return counts, nil
	}

	lo := opts.MinDoc
	hi := r.DocCount()
	if opts.hasUpperBound() && opts.MaxDoc < hi {
		hi = opts.MaxDoc
	}
	if lastEnd := runs[len(runs)-1].EndDoc; lastEnd < hi {
		hi = lastEnd
	}
	if lo >= hi {
		return counts, nil
	}

	var stack [256]uint64
	dst := counts
	useStack := numBuckets <= len(stack)
	if useStack {
		dst = stack[:numBuckets]
	}
	limit := uint32(numBuckets)
	filter := opts.Filter

	finish := func() ([]uint64, error) {
		if useStack {
			copy(counts, stack[:numBuckets])
		}
		return counts, nil
	}

	switch plan.kind {
	case textV3PlanMatchAll:
		accumRangeRLE(lo, hi, runs, limit, filter, dst)
		return finish()

	case textV3PlanPhrase:
		ri := sort.Search(len(runs), func(i int) bool { return runs[i].EndDoc > lo })
		err := r.execPhraseDirectRange(plan, lo, hi, true, func(docID uint32) bool {
			if filter == nil || filter(docID) {
				for docID >= runs[ri].EndDoc {
					ri++
				}
				if b := runs[ri].Bucket; b < limit {
					dst[b]++
				}
			}
			return true
		})
		if err != nil {
			return nil, err
		}
		return finish()

	case textV3PlanAnd:
		if phrase, andTerms, ok := extractPhraseAndTerms(plan); ok {
			ri := sort.Search(len(runs), func(i int) bool { return runs[i].EndDoc > lo })
			err := r.execPhraseAndTermsRange(phrase, andTerms, lo, hi, true, func(docID uint32) bool {
				if filter == nil || filter(docID) {
					for docID >= runs[ri].EndDoc {
						ri++
					}
					if b := runs[ri].Bucket; b < limit {
						dst[b]++
					}
				}
				return true
			})
			if err != nil {
				return nil, err
			}
			return finish()
		}

	case textV3PlanTerm:
		pit, err := r.ReadPostings(plan.term)
		if err != nil {
			return nil, err
		}
		if err := accumPostingRLE(pit, lo, hi, runs, limit, filter, dst); err != nil {
			return nil, err
		}
		return finish()
	}

	if bs, ok, err := r.tryBuildPlanBitset(plan); err != nil {
		return nil, err
	} else if ok {
		accumBitsetRLE(bs.words, lo, hi, runs, limit, filter, dst)
		bs.release()
		return finish()
	}

	it, err := r.materializePlan(plan, false)
	if err != nil {
		return nil, err
	}
	switch v := it.(type) {
	case *textV3BitsetIter:
		accumBitsetRLE(v.words, lo, hi, runs, limit, filter, dst)
	case *textV3PostingDocIter:
		if err := accumPostingRLE(v.it, lo, hi, runs, limit, filter, dst); err != nil {
			return nil, err
		}
	case *textV3RangeIter:
		accumRangeRLE(lo, hi, runs, limit, filter, dst)
	default:
		ri := sort.Search(len(runs), func(i int) bool { return runs[i].EndDoc > lo })
		var doc uint32
		var ok bool
		if lo > 0 {
			doc, ok = it.Advance(lo)
		} else {
			doc, ok = it.Next()
		}
		if filter == nil {
			for ok && doc < hi {
				for doc >= runs[ri].EndDoc {
					ri++
				}
				if b := runs[ri].Bucket; b < limit {
					dst[b]++
				}
				doc, ok = it.Next()
			}
		} else {
			for ok && doc < hi {
				if filter(doc) {
					for doc >= runs[ri].EndDoc {
						ri++
					}
					if b := runs[ri].Bucket; b < limit {
						dst[b]++
					}
				}
				doc, ok = it.Next()
			}
		}
		if err := it.Err(); err != nil {
			return nil, err
		}
	}
	return finish()
}

// GroupByCountRLEPair aggregates exact per-(a,b) 2-key group document counts
// into a flat []uint64 slice of length nA*nB indexed by a*nB + b when both
// grouping columns are run-length-encoded. runsA and runsB must each be sorted
// by strictly increasing EndDoc covering [0, lastEndDoc).
//
// For bitset results without a scalar filter, it maintains two monotonic run
// cursors riA and riB, intersects their current segment [cur, segEnd), and
// accumulates matched docs via bits.OnesCount64 (countBitsetWordsRange). For
// posting iterators, it uses monotonic pointer scans with zero closures and
// zero map lookups.
func (r *TextV3Reader) GroupByCountRLEPair(
	expr TextV3Expr,
	opts TextV3ExecOptions,
	nA, nB int,
	runsA, runsB []TextV3DocRun,
) ([]uint64, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if nA < 0 || nB < 0 {
		return nil, fmt.Errorf("collections: GroupByCountRLEPair nA=%d nB=%d must be non-negative", nA, nB)
	}
	const maxInt = int(^uint(0) >> 1)
	if nA > 0 && nB > maxInt/nA {
		return nil, fmt.Errorf("collections: GroupByCountRLEPair nA=%d * nB=%d overflows int", nA, nB)
	}
	totalBuckets := nA * nB
	counts := make([]uint64, totalBuckets)
	if totalBuckets == 0 || len(runsA) == 0 || len(runsB) == 0 || expr == nil || opts.isEmptyRange() {
		return counts, nil
	}
	var prevEnd uint32
	for i, run := range runsA {
		if run.EndDoc <= prevEnd {
			return nil, fmt.Errorf("collections: GroupByCountRLEPair runsA[%d].EndDoc %d must be > previous EndDoc %d", i, run.EndDoc, prevEnd)
		}
		prevEnd = run.EndDoc
	}
	prevEnd = 0
	for i, run := range runsB {
		if run.EndDoc <= prevEnd {
			return nil, fmt.Errorf("collections: GroupByCountRLEPair runsB[%d].EndDoc %d must be > previous EndDoc %d", i, run.EndDoc, prevEnd)
		}
		prevEnd = run.EndDoc
	}

	plan, err := r.planExpr(expr)
	if err != nil {
		return nil, err
	}
	if plan.kind == textV3PlanEmpty {
		return counts, nil
	}

	lo := opts.MinDoc
	hi := r.DocCount()
	if opts.hasUpperBound() && opts.MaxDoc < hi {
		hi = opts.MaxDoc
	}
	if lastEnd := runsA[len(runsA)-1].EndDoc; lastEnd < hi {
		hi = lastEnd
	}
	if lastEnd := runsB[len(runsB)-1].EndDoc; lastEnd < hi {
		hi = lastEnd
	}
	if lo >= hi {
		return counts, nil
	}

	var stack [256]uint64
	dst := counts
	useStack := totalBuckets <= len(stack)
	if useStack {
		dst = stack[:totalBuckets]
	}
	limitA := uint32(nA)
	limitB := uint32(nB)
	filter := opts.Filter

	finish := func() ([]uint64, error) {
		if useStack {
			copy(counts, stack[:totalBuckets])
		}
		return counts, nil
	}

	switch plan.kind {
	case textV3PlanMatchAll:
		accumRangeRLEPair(lo, hi, runsA, runsB, nA, nB, filter, dst)
		return finish()

	case textV3PlanPhrase:
		riA := sort.Search(len(runsA), func(i int) bool { return runsA[i].EndDoc > lo })
		riB := sort.Search(len(runsB), func(i int) bool { return runsB[i].EndDoc > lo })
		err := r.execPhraseDirectRange(plan, lo, hi, true, func(docID uint32) bool {
			if filter == nil || filter(docID) {
				for docID >= runsA[riA].EndDoc {
					riA++
				}
				for docID >= runsB[riB].EndDoc {
					riB++
				}
				a := runsA[riA].Bucket
				b := runsB[riB].Bucket
				if a < limitA && b < limitB {
					dst[int(a)*nB+int(b)]++
				}
			}
			return true
		})
		if err != nil {
			return nil, err
		}
		return finish()

	case textV3PlanAnd:
		if phrase, andTerms, ok := extractPhraseAndTerms(plan); ok {
			riA := sort.Search(len(runsA), func(i int) bool { return runsA[i].EndDoc > lo })
			riB := sort.Search(len(runsB), func(i int) bool { return runsB[i].EndDoc > lo })
			err := r.execPhraseAndTermsRange(phrase, andTerms, lo, hi, true, func(docID uint32) bool {
				if filter == nil || filter(docID) {
					for docID >= runsA[riA].EndDoc {
						riA++
					}
					for docID >= runsB[riB].EndDoc {
						riB++
					}
					a := runsA[riA].Bucket
					b := runsB[riB].Bucket
					if a < limitA && b < limitB {
						dst[int(a)*nB+int(b)]++
					}
				}
				return true
			})
			if err != nil {
				return nil, err
			}
			return finish()
		}

	case textV3PlanTerm:
		pit, err := r.ReadPostings(plan.term)
		if err != nil {
			return nil, err
		}
		if err := accumPostingRLEPair(pit, lo, hi, runsA, runsB, nA, nB, filter, dst); err != nil {
			return nil, err
		}
		return finish()
	}

	if bs, ok, err := r.tryBuildPlanBitset(plan); err != nil {
		return nil, err
	} else if ok {
		accumBitsetRLEPair(bs.words, lo, hi, runsA, runsB, nA, nB, filter, dst)
		bs.release()
		return finish()
	}

	it, err := r.materializePlan(plan, false)
	if err != nil {
		return nil, err
	}
	switch v := it.(type) {
	case *textV3BitsetIter:
		accumBitsetRLEPair(v.words, lo, hi, runsA, runsB, nA, nB, filter, dst)
	case *textV3PostingDocIter:
		if err := accumPostingRLEPair(v.it, lo, hi, runsA, runsB, nA, nB, filter, dst); err != nil {
			return nil, err
		}
	case *textV3RangeIter:
		accumRangeRLEPair(lo, hi, runsA, runsB, nA, nB, filter, dst)
	default:
		riA := sort.Search(len(runsA), func(i int) bool { return runsA[i].EndDoc > lo })
		riB := sort.Search(len(runsB), func(i int) bool { return runsB[i].EndDoc > lo })
		var doc uint32
		var ok bool
		if lo > 0 {
			doc, ok = it.Advance(lo)
		} else {
			doc, ok = it.Next()
		}
		if filter == nil {
			for ok && doc < hi {
				for doc >= runsA[riA].EndDoc {
					riA++
				}
				for doc >= runsB[riB].EndDoc {
					riB++
				}
				a := runsA[riA].Bucket
				b := runsB[riB].Bucket
				if a < limitA && b < limitB {
					dst[int(a)*nB+int(b)]++
				}
				doc, ok = it.Next()
			}
		} else {
			for ok && doc < hi {
				if filter(doc) {
					for doc >= runsA[riA].EndDoc {
						riA++
					}
					for doc >= runsB[riB].EndDoc {
						riB++
					}
					a := runsA[riA].Bucket
					b := runsB[riB].Bucket
					if a < limitA && b < limitB {
						dst[int(a)*nB+int(b)]++
					}
				}
				doc, ok = it.Next()
			}
		}
		if err := it.Err(); err != nil {
			return nil, err
		}
	}
	return finish()
}

func (r *TextV3Reader) tryBuildPlanBitset(plan *textV3Plan) (*textV3Bitset, bool, error) {
	if r.docCount == 0 || r.docCount > textV3BitsetMaxDocs {
		return nil, false, nil
	}
	switch plan.kind {
	case textV3PlanNot:
		incTerms, incOK := extractTermList(plan.include)
		excTerms, excOK := extractTermList(plan.exclude)
		var incBS, excBS *textV3Bitset
		if incOK && excOK {
			allTerms := make([]TextV3TermInfo, 0, len(incTerms)+len(excTerms))
			allTerms = append(allTerms, incTerms...)
			allTerms = append(allTerms, excTerms...)
			pits, err := r.ReadPostingsBatch(allTerms)
			if err != nil {
				return nil, false, err
			}
			incBS = acquireTextV3Bitset(r.docCount - 1)
			excBS = acquireTextV3Bitset(r.docCount - 1)
			for _, pit := range pits[:len(incTerms)] {
				if err := pit.setBitset(incBS.words); err != nil {
					incBS.release()
					excBS.release()
					return nil, false, err
				}
			}
			for _, pit := range pits[len(incTerms):] {
				if err := pit.setBitset(excBS.words); err != nil {
					incBS.release()
					excBS.release()
					return nil, false, err
				}
			}
		} else {
			var err error
			incBS, err = r.materializePlanBitset(plan.include)
			if err != nil {
				return nil, false, err
			}
			excBS, err = r.materializePlanBitset(plan.exclude)
			if err != nil {
				incBS.release()
				return nil, false, err
			}
		}
		incBS.andNot(excBS)
		excBS.release()
		return incBS, true, nil

	case textV3PlanOr:
		if r.canUseBitsetForOr(plan, false) {
			return r.buildOrBitset(plan, true)
		}

	case textV3PlanAnd:
		if allTermPlans(plan.children) && shouldUseDenseAndBitset(r.docCount, len(plan.children), uint32(plan.cost)) {
			termInfos := make([]TextV3TermInfo, len(plan.children))
			for i, ch := range plan.children {
				termInfos[i] = ch.term
			}
			pits, err := r.ReadPostingsBatch(termInfos)
			if err != nil {
				return nil, false, err
			}
			sort.SliceStable(pits, func(i, j int) bool {
				return pits[i].DocCount() < pits[j].DocCount()
			})
			acc := acquireTextV3Bitset(r.docCount - 1)
			if len(pits) == 0 || pits[0] == nil || pits[0].DocCount() == 0 {
				return acc, true, nil
			}
			if err := pits[0].setBitset(acc.words); err != nil {
				acc.release()
				return nil, false, err
			}
			tmp := acquireTextV3Bitset(r.docCount - 1)
			defer tmp.release()
			for i := 1; i < len(pits); i++ {
				clear(tmp.words)
				if err := pits[i].setBitset(tmp.words); err != nil {
					acc.release()
					return nil, false, err
				}
				acc.and(tmp)
			}
			return acc, true, nil
		}

	case textV3PlanMinMatch:
		if plan.minMatch == 2 && plan.cost >= uint64(r.docCount)/8 && allTermPlans(plan.children) {
			termInfos := make([]TextV3TermInfo, len(plan.children))
			for i, ch := range plan.children {
				termInfos[i] = ch.term
			}
			pits, err := r.ReadPostingsBatch(termInfos)
			if err != nil {
				return nil, false, err
			}
			seen1 := acquireTextV3Bitset(r.docCount - 1)
			defer seen1.release()
			seen2 := acquireTextV3Bitset(r.docCount - 1)
			for _, pit := range pits {
				if err := pit.addMinMatch2Bitsets(seen1.words, seen2.words); err != nil {
					seen2.release()
					return nil, false, err
				}
			}
			return seen2, true, nil
		}
	}
	return nil, false, nil
}

func accumPostingDenseU8(pit *TextV3PostingIter, lo, hi, base uint32, flatU8 []uint8, filter TextV3DocFilter, stack *[256]uint64) error {
	var doc uint32
	var ok bool
	if lo > 0 {
		doc, ok = pit.Advance(lo)
	} else {
		doc, ok = pit.Next()
	}
	if filter == nil {
		for ok && doc < hi {
			stack[flatU8[doc-base]]++
			doc, ok = pit.Next()
		}
	} else {
		for ok && doc < hi {
			if filter(doc) {
				stack[flatU8[doc-base]]++
			}
			doc, ok = pit.Next()
		}
	}
	return pit.Err()
}

func accumBitsetDenseU8(words []uint64, lo, hi, base uint32, flatU8 []uint8, filter TextV3DocFilter, stack *[256]uint64) {
	if lo >= hi || len(words) == 0 {
		return
	}
	maxWord := len(words) - 1
	firstWord := int(lo >> 6)
	if firstWord > maxWord {
		return
	}
	lastWord := int((hi - 1) >> 6)
	firstMask := ^uint64(0) << (lo & 63)
	lastMask := ^uint64(0)
	if lastWord > maxWord {
		lastWord = maxWord
	} else if lastRem := hi & 63; lastRem != 0 {
		lastMask = (uint64(1) << lastRem) - 1
	}
	if filter == nil {
		for wi := firstWord; wi <= lastWord; wi++ {
			w := words[wi]
			if wi == firstWord {
				w &= firstMask
			}
			if wi == lastWord {
				w &= lastMask
			}
			if w == 0 {
				continue
			}
			wordBase := uint32(wi<<6) - base
			for w != 0 {
				tz := uint32(bits.TrailingZeros64(w))
				stack[flatU8[wordBase+tz]]++
				w &= w - 1
			}
		}
		return
	}
	for wi := firstWord; wi <= lastWord; wi++ {
		w := words[wi]
		if wi == firstWord {
			w &= firstMask
		}
		if wi == lastWord {
			w &= lastMask
		}
		if w == 0 {
			continue
		}
		docBase := uint32(wi << 6)
		for w != 0 {
			tz := uint32(bits.TrailingZeros64(w))
			doc := docBase + tz
			if filter(doc) {
				stack[flatU8[doc-base]]++
			}
			w &= w - 1
		}
	}
}

func accumRangeDenseU8Pair(lo, hi, baseA uint32, flatA []uint8, baseB uint32, flatB []uint8, limitA, limitB uint32, filter TextV3DocFilter, dst []uint64) {
	if filter == nil {
		aSlice := flatA[lo-baseA : hi-baseA]
		bSlice := flatB[lo-baseB : hi-baseB]
		for i, av := range aSlice {
			a := uint32(av)
			b := uint32(bSlice[i])
			if a < limitA && b < limitB {
				dst[a*limitB+b]++
			}
		}
		return
	}
	for doc := lo; doc < hi; doc++ {
		if filter(doc) {
			a := uint32(flatA[doc-baseA])
			b := uint32(flatB[doc-baseB])
			if a < limitA && b < limitB {
				dst[a*limitB+b]++
			}
		}
	}
}

func accumPostingDenseU8Pair(pit *TextV3PostingIter, lo, hi, baseA uint32, flatA []uint8, baseB uint32, flatB []uint8, limitA, limitB uint32, filter TextV3DocFilter, dst []uint64) error {
	var doc uint32
	var ok bool
	if lo > 0 {
		doc, ok = pit.Advance(lo)
	} else {
		doc, ok = pit.Next()
	}
	if filter == nil {
		for ok && doc < hi {
			a := uint32(flatA[doc-baseA])
			b := uint32(flatB[doc-baseB])
			if a < limitA && b < limitB {
				dst[a*limitB+b]++
			}
			doc, ok = pit.Next()
		}
	} else {
		for ok && doc < hi {
			if filter(doc) {
				a := uint32(flatA[doc-baseA])
				b := uint32(flatB[doc-baseB])
				if a < limitA && b < limitB {
					dst[a*limitB+b]++
				}
			}
			doc, ok = pit.Next()
		}
	}
	return pit.Err()
}

func accumBitsetDenseU8Pair(words []uint64, lo, hi, baseA uint32, flatA []uint8, baseB uint32, flatB []uint8, limitA, limitB uint32, filter TextV3DocFilter, dst []uint64) {
	if lo >= hi || len(words) == 0 {
		return
	}
	maxWord := len(words) - 1
	firstWord := int(lo >> 6)
	if firstWord > maxWord {
		return
	}
	lastWord := int((hi - 1) >> 6)
	firstMask := ^uint64(0) << (lo & 63)
	lastMask := ^uint64(0)
	if lastWord > maxWord {
		lastWord = maxWord
	} else if lastRem := hi & 63; lastRem != 0 {
		lastMask = (uint64(1) << lastRem) - 1
	}
	if filter == nil {
		for wi := firstWord; wi <= lastWord; wi++ {
			w := words[wi]
			if wi == firstWord {
				w &= firstMask
			}
			if wi == lastWord {
				w &= lastMask
			}
			if w == 0 {
				continue
			}
			wordBaseA := uint32(wi<<6) - baseA
			wordBaseB := uint32(wi<<6) - baseB
			for w != 0 {
				tz := uint32(bits.TrailingZeros64(w))
				a := uint32(flatA[wordBaseA+tz])
				b := uint32(flatB[wordBaseB+tz])
				if a < limitA && b < limitB {
					dst[a*limitB+b]++
				}
				w &= w - 1
			}
		}
		return
	}
	for wi := firstWord; wi <= lastWord; wi++ {
		w := words[wi]
		if wi == firstWord {
			w &= firstMask
		}
		if wi == lastWord {
			w &= lastMask
		}
		if w == 0 {
			continue
		}
		docBase := uint32(wi << 6)
		for w != 0 {
			tz := uint32(bits.TrailingZeros64(w))
			doc := docBase + tz
			if filter(doc) {
				a := uint32(flatA[doc-baseA])
				b := uint32(flatB[doc-baseB])
				if a < limitA && b < limitB {
					dst[a*limitB+b]++
				}
			}
			w &= w - 1
		}
	}
}

func accumRangeRLE(lo, hi uint32, runs []TextV3DocRun, limit uint32, filter TextV3DocFilter, dst []uint64) {
	ri := sort.Search(len(runs), func(i int) bool { return runs[i].EndDoc > lo })
	cur := lo
	if filter == nil {
		for cur < hi && ri < len(runs) {
			runEnd := runs[ri].EndDoc
			if runEnd > hi {
				runEnd = hi
			}
			if b := runs[ri].Bucket; b < limit {
				dst[b] += uint64(runEnd - cur)
			}
			cur = runEnd
			ri++
		}
		return
	}
	for cur < hi && ri < len(runs) {
		runEnd := runs[ri].EndDoc
		if runEnd > hi {
			runEnd = hi
		}
		b := runs[ri].Bucket
		if b < limit {
			for doc := cur; doc < runEnd; doc++ {
				if filter(doc) {
					dst[b]++
				}
			}
		}
		cur = runEnd
		ri++
	}
}

func accumPostingRLE(pit *TextV3PostingIter, lo, hi uint32, runs []TextV3DocRun, limit uint32, filter TextV3DocFilter, dst []uint64) error {
	ri := sort.Search(len(runs), func(i int) bool { return runs[i].EndDoc > lo })
	var doc uint32
	var ok bool
	if lo > 0 {
		doc, ok = pit.Advance(lo)
	} else {
		doc, ok = pit.Next()
	}
	if filter == nil {
		for ok && doc < hi {
			for doc >= runs[ri].EndDoc {
				ri++
			}
			if b := runs[ri].Bucket; b < limit {
				dst[b]++
			}
			doc, ok = pit.Next()
		}
	} else {
		for ok && doc < hi {
			if filter(doc) {
				for doc >= runs[ri].EndDoc {
					ri++
				}
				if b := runs[ri].Bucket; b < limit {
					dst[b]++
				}
			}
			doc, ok = pit.Next()
		}
	}
	return pit.Err()
}

func countBitsetWordsRange(words []uint64, lo, hi uint32) uint64 {
	if lo >= hi || len(words) == 0 {
		return 0
	}
	maxWord := len(words) - 1
	startWord := int(lo >> 6)
	if startWord > maxWord {
		return 0
	}
	endWord := int((hi - 1) >> 6)
	loMask := ^uint64(0) << (lo & 63)
	hiMask := ^uint64(0)
	if endWord > maxWord {
		endWord = maxWord
	} else if hiBits := hi & 63; hiBits != 0 {
		hiMask = (uint64(1) << hiBits) - 1
	}
	if startWord == endWord {
		return uint64(bits.OnesCount64(words[startWord] & loMask & hiMask))
	}
	total := uint64(bits.OnesCount64(words[startWord] & loMask))
	for w := startWord + 1; w < endWord; w++ {
		total += uint64(bits.OnesCount64(words[w]))
	}
	total += uint64(bits.OnesCount64(words[endWord] & hiMask))
	return total
}

func accumBitsetRLE(words []uint64, lo, hi uint32, runs []TextV3DocRun, limit uint32, filter TextV3DocFilter, dst []uint64) {
	if lo >= hi || len(words) == 0 {
		return
	}
	ri := sort.Search(len(runs), func(i int) bool { return runs[i].EndDoc > lo })
	if filter == nil {
		cur := lo
		for cur < hi && ri < len(runs) {
			runEnd := runs[ri].EndDoc
			if runEnd > hi {
				runEnd = hi
			}
			if b := runs[ri].Bucket; b < limit {
				dst[b] += countBitsetWordsRange(words, cur, runEnd)
			}
			cur = runEnd
			ri++
		}
		return
	}
	maxWord := len(words) - 1
	firstWord := int(lo >> 6)
	if firstWord > maxWord {
		return
	}
	lastWord := int((hi - 1) >> 6)
	firstMask := ^uint64(0) << (lo & 63)
	lastMask := ^uint64(0)
	if lastWord > maxWord {
		lastWord = maxWord
	} else if lastRem := hi & 63; lastRem != 0 {
		lastMask = (uint64(1) << lastRem) - 1
	}
	for wi := firstWord; wi <= lastWord; wi++ {
		w := words[wi]
		if wi == firstWord {
			w &= firstMask
		}
		if wi == lastWord {
			w &= lastMask
		}
		if w == 0 {
			continue
		}
		docBase := uint32(wi << 6)
		for w != 0 {
			tz := uint32(bits.TrailingZeros64(w))
			doc := docBase + tz
			if filter(doc) {
				for doc >= runs[ri].EndDoc {
					ri++
				}
				if b := runs[ri].Bucket; b < limit {
					dst[b]++
				}
			}
			w &= w - 1
		}
	}
}

func accumRangeRLEPair(lo, hi uint32, runsA, runsB []TextV3DocRun, nA, nB int, filter TextV3DocFilter, dst []uint64) {
	riA := sort.Search(len(runsA), func(i int) bool { return runsA[i].EndDoc > lo })
	riB := sort.Search(len(runsB), func(i int) bool { return runsB[i].EndDoc > lo })
	limitA := uint32(nA)
	limitB := uint32(nB)
	cur := lo
	if filter == nil {
		for cur < hi && riA < len(runsA) && riB < len(runsB) {
			segEnd := runsA[riA].EndDoc
			if endB := runsB[riB].EndDoc; endB < segEnd {
				segEnd = endB
			}
			if segEnd > hi {
				segEnd = hi
			}
			a := runsA[riA].Bucket
			b := runsB[riB].Bucket
			if a < limitA && b < limitB {
				dst[int(a)*nB+int(b)] += uint64(segEnd - cur)
			}
			cur = segEnd
			if runsA[riA].EndDoc <= cur {
				riA++
			}
			if runsB[riB].EndDoc <= cur {
				riB++
			}
		}
		return
	}
	for cur < hi && riA < len(runsA) && riB < len(runsB) {
		segEnd := runsA[riA].EndDoc
		if endB := runsB[riB].EndDoc; endB < segEnd {
			segEnd = endB
		}
		if segEnd > hi {
			segEnd = hi
		}
		a := runsA[riA].Bucket
		b := runsB[riB].Bucket
		if a < limitA && b < limitB {
			bucket := int(a)*nB + int(b)
			for doc := cur; doc < segEnd; doc++ {
				if filter(doc) {
					dst[bucket]++
				}
			}
		}
		cur = segEnd
		if runsA[riA].EndDoc <= cur {
			riA++
		}
		if runsB[riB].EndDoc <= cur {
			riB++
		}
	}
}

func accumPostingRLEPair(pit *TextV3PostingIter, lo, hi uint32, runsA, runsB []TextV3DocRun, nA, nB int, filter TextV3DocFilter, dst []uint64) error {
	riA := sort.Search(len(runsA), func(i int) bool { return runsA[i].EndDoc > lo })
	riB := sort.Search(len(runsB), func(i int) bool { return runsB[i].EndDoc > lo })
	limitA := uint32(nA)
	limitB := uint32(nB)
	var doc uint32
	var ok bool
	if lo > 0 {
		doc, ok = pit.Advance(lo)
	} else {
		doc, ok = pit.Next()
	}
	if filter == nil {
		for ok && doc < hi {
			for doc >= runsA[riA].EndDoc {
				riA++
			}
			for doc >= runsB[riB].EndDoc {
				riB++
			}
			a := runsA[riA].Bucket
			b := runsB[riB].Bucket
			if a < limitA && b < limitB {
				dst[int(a)*nB+int(b)]++
			}
			doc, ok = pit.Next()
		}
	} else {
		for ok && doc < hi {
			if filter(doc) {
				for doc >= runsA[riA].EndDoc {
					riA++
				}
				for doc >= runsB[riB].EndDoc {
					riB++
				}
				a := runsA[riA].Bucket
				b := runsB[riB].Bucket
				if a < limitA && b < limitB {
					dst[int(a)*nB+int(b)]++
				}
			}
			doc, ok = pit.Next()
		}
	}
	return pit.Err()
}

func accumBitsetRLEPair(words []uint64, lo, hi uint32, runsA, runsB []TextV3DocRun, nA, nB int, filter TextV3DocFilter, dst []uint64) {
	if lo >= hi || len(words) == 0 {
		return
	}
	riA := sort.Search(len(runsA), func(i int) bool { return runsA[i].EndDoc > lo })
	riB := sort.Search(len(runsB), func(i int) bool { return runsB[i].EndDoc > lo })
	limitA := uint32(nA)
	limitB := uint32(nB)
	if filter == nil {
		cur := lo
		for cur < hi && riA < len(runsA) && riB < len(runsB) {
			segEnd := runsA[riA].EndDoc
			if endB := runsB[riB].EndDoc; endB < segEnd {
				segEnd = endB
			}
			if segEnd > hi {
				segEnd = hi
			}
			a := runsA[riA].Bucket
			b := runsB[riB].Bucket
			if a < limitA && b < limitB {
				dst[int(a)*nB+int(b)] += countBitsetWordsRange(words, cur, segEnd)
			}
			cur = segEnd
			if runsA[riA].EndDoc <= cur {
				riA++
			}
			if runsB[riB].EndDoc <= cur {
				riB++
			}
		}
		return
	}
	maxWord := len(words) - 1
	firstWord := int(lo >> 6)
	if firstWord > maxWord {
		return
	}
	lastWord := int((hi - 1) >> 6)
	firstMask := ^uint64(0) << (lo & 63)
	lastMask := ^uint64(0)
	if lastWord > maxWord {
		lastWord = maxWord
	} else if lastRem := hi & 63; lastRem != 0 {
		lastMask = (uint64(1) << lastRem) - 1
	}
	for wi := firstWord; wi <= lastWord; wi++ {
		w := words[wi]
		if wi == firstWord {
			w &= firstMask
		}
		if wi == lastWord {
			w &= lastMask
		}
		if w == 0 {
			continue
		}
		docBase := uint32(wi << 6)
		for w != 0 {
			tz := uint32(bits.TrailingZeros64(w))
			doc := docBase + tz
			if filter(doc) {
				for doc >= runsA[riA].EndDoc {
					riA++
				}
				for doc >= runsB[riB].EndDoc {
					riB++
				}
				a := runsA[riA].Bucket
				b := runsB[riB].Bucket
				if a < limitA && b < limitB {
					dst[int(a)*nB+int(b)]++
				}
			}
			w &= w - 1
		}
	}
}

// CollectLimit collects up to limit matching docIDs in ascending docID order
// and stops immediately once limit documents have been collected.
//
// When a split is sorted by Timestamp DESC (or (ServiceName, Timestamp DESC)
// with ServiceName pinned via opts.MinDoc/MaxDoc), CollectLimit directly
// satisfies ORDER BY Timestamp DESC LIMIT N without scanning the rest of the split.
func (r *TextV3Reader) CollectLimit(expr TextV3Expr, opts TextV3ExecOptions, limit int) ([]uint32, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if limit <= 0 || expr == nil || opts.isEmptyRange() {
		return nil, nil
	}

	plan, err := r.planExpr(expr)
	if err != nil {
		return nil, err
	}
	if plan.kind == textV3PlanEmpty {
		return nil, nil
	}

	res := make([]uint32, 0, min(limit, 1024))
	hasUpper := opts.hasUpperBound()
	maxDoc := opts.MaxDoc
	filter := opts.Filter

	// earlyExit=true ensures streaming iterators (never full bitset materialization).
	// For standalone Phrase, materializePlan returns textV3PhraseIter with 2-stage
	// progressive rarest-pair lazy position loading and immediate early stop at limit.
	it, err := r.materializePlan(plan, true)
	if err != nil {
		return nil, err
	}

	var doc uint32
	var ok bool
	if opts.MinDoc > 0 {
		doc, ok = it.Advance(opts.MinDoc)
	} else {
		doc, ok = it.Next()
	}
	for ok {
		if hasUpper && doc >= maxDoc {
			break
		}
		if filter == nil || filter(doc) {
			res = append(res, doc)
			if len(res) >= limit {
				return res, nil
			}
		}
		doc, ok = it.Next()
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return res, nil
}

// CollectTopK returns up to k matching documents with the highest scores as
// computed by scoreFn, ordered by Score DESC (ties broken by DocID ASC).
func (r *TextV3Reader) CollectTopK(
	expr TextV3Expr,
	opts TextV3ExecOptions,
	k int,
	scoreFn func(docID uint32) int64,
) ([]TextV3ScoredDoc, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if scoreFn == nil {
		return nil, errors.New("collections: TextV3Reader.CollectTopK scoreFn is nil")
	}
	if k <= 0 || expr == nil || opts.isEmptyRange() {
		return nil, nil
	}

	h := newTopKMinHeap(k)
	err := r.ForEach(expr, opts, func(docID uint32) bool {
		h.push(docID, scoreFn(docID))
		return true
	})
	if err != nil {
		return nil, err
	}
	return h.drainSortedDesc(), nil
}

// CollectTopKSortedSlices returns up to k matching documents with the highest
// scores across multiple contiguous docID slices (e.g. per-ServiceName partitions
// in a split sorted by (ServiceName, Timestamp DESC)).
//
// Within each slice [MinDoc, MaxDoc), scoreFn(docID) must be monotonically
// non-increasing. Scanning of a slice stops immediately as soon as the heap is
// full and a candidate's score is strictly less than the current heap minimum.
// If a slice specifies HasMaxScore and MaxScore < heap minimum, the entire slice
// is skipped without touching postings.
func (r *TextV3Reader) CollectTopKSortedSlices(
	expr TextV3Expr,
	slicesIn []TextV3SortedSlice,
	filter TextV3DocFilter,
	k int,
	scoreFn func(docID uint32) int64,
) ([]TextV3ScoredDoc, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrTextV3Corrupt)
	}
	if scoreFn == nil {
		return nil, errors.New("collections: TextV3Reader.CollectTopKSortedSlices scoreFn is nil")
	}
	if k <= 0 || expr == nil || len(slicesIn) == 0 {
		return nil, nil
	}

	plan, err := r.planExpr(expr)
	if err != nil {
		return nil, err
	}
	if plan.kind == textV3PlanEmpty {
		return nil, nil
	}

	// Copy and optionally order slices by MaxScore DESC when all slices provide
	// MaxScore so the heap threshold rises as quickly as possible.
	ordered := make([]TextV3SortedSlice, 0, len(slicesIn))
	allHaveMax := true
	for _, s := range slicesIn {
		if s.MinDoc >= s.MaxDoc {
			continue
		}
		if !s.HasMaxScore {
			allHaveMax = false
		}
		ordered = append(ordered, s)
	}
	if len(ordered) == 0 {
		return nil, nil
	}
	if allHaveMax {
		sort.SliceStable(ordered, func(i, j int) bool {
			return ordered[i].MaxScore > ordered[j].MaxScore
		})
	} else {
		sort.SliceStable(ordered, func(i, j int) bool {
			return ordered[i].MinDoc < ordered[j].MinDoc
		})
	}

	// Materialize the iterator ONCE (reused across slices via Reset with 0 extra I/O).
	it, err := r.materializePlan(plan, true)
	if err != nil {
		return nil, err
	}

	h := newTopKMinHeap(k)
	var prevEnd uint32

	for i, s := range ordered {
		if s.HasMaxScore && h.full() && s.MaxScore < h.minScore() {
			continue
		}
		if i > 0 && s.MinDoc < prevEnd {
			it.Reset()
		}
		prevEnd = s.MaxDoc

		doc, ok := it.Advance(s.MinDoc)
		for ok && doc < s.MaxDoc {
			score := scoreFn(doc)
			if h.full() && score < h.minScore() {
				// Scores are non-increasing within this slice; no later doc can enter top-K.
				break
			}
			if filter == nil || filter(doc) {
				h.push(doc, score)
			}
			doc, ok = it.Next()
		}
		if err := it.Err(); err != nil {
			return nil, err
		}
	}

	return h.drainSortedDesc(), nil
}

// --- Top-K bounded min-heap (keeps highest Score, ties broken by smaller DocID) ---

type topKMinHeap struct {
	limit int
	items []TextV3ScoredDoc
}

func newTopKMinHeap(k int) topKMinHeap {
	return topKMinHeap{
		limit: k,
		items: make([]TextV3ScoredDoc, 0, min(k, 1024)),
	}
}

func (h *topKMinHeap) full() bool {
	return len(h.items) >= h.limit
}

func (h *topKMinHeap) minScore() int64 {
	return h.items[0].Score
}

// worseThan reports whether a is strictly worse than b (should sit closer to
// the min-heap root for eviction): lower Score is worse; for equal Score,
// larger DocID is worse.
func topKWorse(a, b TextV3ScoredDoc) bool {
	if a.Score != b.Score {
		return a.Score < b.Score
	}
	return a.DocID > b.DocID
}

func (h *topKMinHeap) push(docID uint32, score int64) {
	cand := TextV3ScoredDoc{DocID: docID, Score: score}
	if len(h.items) < h.limit {
		h.items = append(h.items, cand)
		h.siftUp(len(h.items) - 1)
		return
	}
	// Replace root only if cand is strictly better than root.
	if topKWorse(h.items[0], cand) {
		h.items[0] = cand
		h.siftDown(0)
	}
}

func (h *topKMinHeap) siftUp(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !topKWorse(h.items[i], h.items[p]) {
			break
		}
		h.items[i], h.items[p] = h.items[p], h.items[i]
		i = p
	}
}

func (h *topKMinHeap) siftDown(i int) {
	n := len(h.items)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && topKWorse(h.items[r], h.items[l]) {
			worst = r
		}
		if !topKWorse(h.items[worst], h.items[i]) {
			break
		}
		h.items[i], h.items[worst] = h.items[worst], h.items[i]
		i = worst
	}
}

func (h *topKMinHeap) drainSortedDesc() []TextV3ScoredDoc {
	sort.Slice(h.items, func(i, j int) bool {
		if h.items[i].Score != h.items[j].Score {
			return h.items[i].Score > h.items[j].Score
		}
		return h.items[i].DocID < h.items[j].DocID
	})
	return h.items
}

// --- Two-phase Query Planner (Phase 1: metadata-only, Phase 2: materialize) ---

type textV3PlanKind uint8

const (
	textV3PlanEmpty textV3PlanKind = iota
	textV3PlanMatchAll
	textV3PlanTerm
	textV3PlanAnd
	textV3PlanOr
	textV3PlanNot
	textV3PlanMinMatch
	textV3PlanPhrase
)

type textV3Plan struct {
	kind     textV3PlanKind
	cost     uint64
	term     TextV3TermInfo
	terms    []TextV3TermInfo // for Phrase (in original order) or flattened term-only OR
	slop     int
	minMatch int
	children []*textV3Plan
	include  *textV3Plan
	exclude  *textV3Plan
}

type textV3CachedTerm struct {
	info  TextV3TermInfo
	found bool
}

func collectExactPlanTerms(expr TextV3Expr, hasPositions bool, out *[]string) {
	if expr == nil {
		return
	}
	switch e := expr.(type) {
	case textV3TermExpr:
		if e.term != "" {
			*out = append(*out, e.term)
		}
	case textV3PhraseExpr:
		if e.slop < 0 || len(e.terms) == 0 {
			return
		}
		if len(e.terms) > 1 && !hasPositions {
			return
		}
		for _, t := range e.terms {
			if t == "" {
				return
			}
		}
		*out = append(*out, e.terms...)
	case textV3AndExpr:
		for _, ch := range e.children {
			collectExactPlanTerms(ch, hasPositions, out)
		}
	case textV3OrExpr:
		for _, ch := range e.children {
			collectExactPlanTerms(ch, hasPositions, out)
		}
	case textV3MinMatchExpr:
		if e.minMatch <= 0 || e.minMatch > len(e.children) {
			return
		}
		for _, ch := range e.children {
			collectExactPlanTerms(ch, hasPositions, out)
		}
	case textV3NotExpr:
		collectExactPlanTerms(e.include, hasPositions, out)
		collectExactPlanTerms(e.exclude, hasPositions, out)
	}
}

func (r *TextV3Reader) planExpr(expr TextV3Expr) (*textV3Plan, error) {
	if expr == nil {
		return &textV3Plan{kind: textV3PlanEmpty}, nil
	}
	var cache map[string]textV3CachedTerm
	var terms []string
	collectExactPlanTerms(expr, r.HasPositions(), &terms)
	if len(terms) >= 2 {
		infos, found, err := r.LookupTermsBatch(terms)
		if err != nil {
			return nil, err
		}
		cache = make(map[string]textV3CachedTerm, len(terms))
		for i, t := range terms {
			cache[t] = textV3CachedTerm{info: infos[i], found: found[i]}
		}
	}
	return r.planExprWithCache(expr, cache)
}

func (r *TextV3Reader) lookupTermCached(term string, cache map[string]textV3CachedTerm) (TextV3TermInfo, bool, error) {
	if cache != nil {
		if c, ok := cache[term]; ok {
			return c.info, c.found, nil
		}
	}
	return r.LookupTerm(term)
}

func (r *TextV3Reader) planExprWithCache(expr TextV3Expr, cache map[string]textV3CachedTerm) (*textV3Plan, error) {
	if expr == nil {
		return &textV3Plan{kind: textV3PlanEmpty}, nil
	}
	switch e := expr.(type) {
	case textV3MatchAllExpr:
		dc := uint64(r.DocCount())
		if dc == 0 {
			return &textV3Plan{kind: textV3PlanEmpty}, nil
		}
		return &textV3Plan{kind: textV3PlanMatchAll, cost: dc}, nil

	case textV3TermExpr:
		if e.term == "" {
			return &textV3Plan{kind: textV3PlanEmpty}, nil
		}
		info, ok, err := r.lookupTermCached(e.term, cache)
		if err != nil {
			return nil, err
		}
		if !ok {
			return &textV3Plan{kind: textV3PlanEmpty}, nil
		}
		return &textV3Plan{kind: textV3PlanTerm, term: info, cost: uint64(info.DocFreq)}, nil

	case textV3AndExpr:
		if len(e.children) == 0 {
			return &textV3Plan{kind: textV3PlanEmpty}, nil
		}
		if len(e.children) == 1 {
			return r.planExprWithCache(e.children[0], cache)
		}
		// Plan cheap exact-term children first so a missing term short-circuits
		// before any lexicon scan (Prefix/Regexp/Suffix/Infix) runs.
		cheap := make([]TextV3Expr, 0, len(e.children))
		rest := make([]TextV3Expr, 0, len(e.children))
		for _, ch := range e.children {
			switch ch.(type) {
			case textV3TermExpr, textV3PhraseExpr, textV3MatchAllExpr:
				cheap = append(cheap, ch)
			default:
				rest = append(rest, ch)
			}
		}
		plans := make([]*textV3Plan, 0, len(e.children))
		for _, group := range [2][]TextV3Expr{cheap, rest} {
			for _, ch := range group {
				p, err := r.planExprWithCache(ch, cache)
				if err != nil {
					return nil, err
				}
				if p.kind == textV3PlanEmpty {
					return &textV3Plan{kind: textV3PlanEmpty}, nil
				}
				if p.kind == textV3PlanMatchAll {
					continue
				}
				if p.kind == textV3PlanAnd {
					plans = append(plans, p.children...)
				} else {
					plans = append(plans, p)
				}
			}
		}
		if len(plans) == 0 {
			return r.planExprWithCache(TextV3MatchAll(), cache)
		}
		if len(plans) == 1 {
			return plans[0], nil
		}
		sort.SliceStable(plans, func(i, j int) bool {
			return plans[i].cost < plans[j].cost
		})
		return &textV3Plan{
			kind:     textV3PlanAnd,
			cost:     plans[0].cost,
			children: plans,
		}, nil

	case textV3OrExpr:
		if len(e.children) == 0 {
			return &textV3Plan{kind: textV3PlanEmpty}, nil
		}
		if len(e.children) == 1 {
			return r.planExprWithCache(e.children[0], cache)
		}
		plans := make([]*textV3Plan, 0, len(e.children))
		var flatTerms []TextV3TermInfo
		allTerms := true
		var sumCost uint64
		for _, ch := range e.children {
			p, err := r.planExprWithCache(ch, cache)
			if err != nil {
				return nil, err
			}
			if p.kind == textV3PlanEmpty {
				continue
			}
			if p.kind == textV3PlanMatchAll {
				return p, nil
			}
			if p.kind == textV3PlanTerm {
				flatTerms = append(flatTerms, p.term)
			} else if p.kind == textV3PlanOr && len(p.terms) > 0 && len(p.children) == 0 {
				flatTerms = append(flatTerms, p.terms...)
			} else {
				allTerms = false
			}
			if p.kind == textV3PlanOr && len(p.children) > 0 {
				plans = append(plans, p.children...)
				sumCost += p.cost
			} else {
				plans = append(plans, p)
				sumCost += p.cost
			}
		}
		if len(plans) == 0 {
			return &textV3Plan{kind: textV3PlanEmpty}, nil
		}
		if len(plans) == 1 {
			return plans[0], nil
		}
		if allTerms && len(flatTerms) >= 2 {
			return &textV3Plan{
				kind:  textV3PlanOr,
				cost:  sumCost,
				terms: flatTerms,
			}, nil
		}
		return &textV3Plan{
			kind:     textV3PlanOr,
			cost:     sumCost,
			children: plans,
		}, nil

	case textV3NotExpr:
		inc, err := r.planExprWithCache(e.include, cache)
		if err != nil {
			return nil, err
		}
		if inc.kind == textV3PlanEmpty {
			return &textV3Plan{kind: textV3PlanEmpty}, nil
		}
		exc, err := r.planExprWithCache(e.exclude, cache)
		if err != nil {
			return nil, err
		}
		if exc.kind == textV3PlanEmpty {
			return inc, nil
		}
		if exc.kind == textV3PlanMatchAll {
			return &textV3Plan{kind: textV3PlanEmpty}, nil
		}
		return &textV3Plan{
			kind:    textV3PlanNot,
			cost:    inc.cost,
			include: inc,
			exclude: exc,
		}, nil

	case textV3MinMatchExpr:
		if e.minMatch <= 0 {
			return r.planExprWithCache(TextV3MatchAll(), cache)
		}
		if e.minMatch > len(e.children) {
			return &textV3Plan{kind: textV3PlanEmpty}, nil
		}
		if e.minMatch == 1 {
			return r.planExprWithCache(TextV3Or(e.children...), cache)
		}
		if e.minMatch == len(e.children) {
			return r.planExprWithCache(TextV3And(e.children...), cache)
		}
		plans := make([]*textV3Plan, 0, len(e.children))
		matchAllCount := 0
		var sumCost uint64
		for _, ch := range e.children {
			p, err := r.planExprWithCache(ch, cache)
			if err != nil {
				return nil, err
			}
			if p.kind == textV3PlanEmpty {
				continue
			}
			if p.kind == textV3PlanMatchAll {
				matchAllCount++
				continue
			}
			plans = append(plans, p)
			sumCost += p.cost
		}
		needed := e.minMatch - matchAllCount
		if needed <= 0 {
			return r.planExprWithCache(TextV3MatchAll(), cache)
		}
		if needed > len(plans) {
			return &textV3Plan{kind: textV3PlanEmpty}, nil
		}
		if needed == 1 {
			if len(plans) == 1 {
				return plans[0], nil
			}
			return &textV3Plan{kind: textV3PlanOr, cost: sumCost, children: plans}, nil
		}
		if needed == len(plans) {
			sort.SliceStable(plans, func(i, j int) bool {
				return plans[i].cost < plans[j].cost
			})
			return &textV3Plan{kind: textV3PlanAnd, cost: plans[0].cost, children: plans}, nil
		}
		sort.SliceStable(plans, func(i, j int) bool {
			return plans[i].cost < plans[j].cost
		})
		return &textV3Plan{
			kind:     textV3PlanMinMatch,
			cost:     sumCost,
			minMatch: needed,
			children: plans,
		}, nil

	case textV3PhraseExpr:
		if e.slop < 0 {
			return nil, fmt.Errorf("collections: TextV3Phrase slop %d must be non-negative", e.slop)
		}
		if len(e.terms) == 0 {
			return &textV3Plan{kind: textV3PlanEmpty}, nil
		}
		if len(e.terms) == 1 {
			return r.planExprWithCache(TextV3Term(e.terms[0]), cache)
		}
		if !r.HasPositions() {
			return nil, errors.New("collections: TextV3Phrase requires a text-v3 index built with StorePositions")
		}
		infos := make([]TextV3TermInfo, len(e.terms))
		var minDF uint64 = ^uint64(0)
		for i, t := range e.terms {
			if t == "" {
				return &textV3Plan{kind: textV3PlanEmpty}, nil
			}
			info, ok, err := r.lookupTermCached(t, cache)
			if err != nil {
				return nil, err
			}
			if !ok {
				return &textV3Plan{kind: textV3PlanEmpty}, nil
			}
			infos[i] = info
			if uint64(info.DocFreq) < minDF {
				minDF = uint64(info.DocFreq)
			}
		}
		return &textV3Plan{
			kind:  textV3PlanPhrase,
			cost:  minDF,
			terms: infos,
			slop:  e.slop,
		}, nil

	case textV3PrefixExpr:
		var matched []TextV3TermInfo
		err := r.ScanLexiconPrefix(e.prefix, func(info TextV3TermInfo) (bool, error) {
			matched = append(matched, info)
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		return planFromExpandedTerms(matched), nil

	case textV3RegexpExpr:
		re, err := regexp.Compile("^(?:" + e.pattern + ")$")
		if err != nil {
			return nil, fmt.Errorf("collections: invalid TextV3Regexp %q: %w", e.pattern, err)
		}
		litPrefix, exact, reqLits := regexpLiteralPrefixAndRequired(e.pattern)
		if exact && re.MatchString(litPrefix) {
			if litPrefix == "" {
				return &textV3Plan{kind: textV3PlanEmpty}, nil
			}
			info, ok, err := r.LookupTerm(litPrefix)
			if err != nil {
				return nil, err
			}
			if !ok {
				return &textV3Plan{kind: textV3PlanEmpty}, nil
			}
			return &textV3Plan{kind: textV3PlanTerm, term: info, cost: uint64(info.DocFreq)}, nil
		}
		var matched []TextV3TermInfo
		scanFn := func(info TextV3TermInfo) (bool, error) {
			if re.MatchString(info.Term) {
				matched = append(matched, info)
			}
			return true, nil
		}
		if r.hasLexBlockFilter() && !buildTextV3LexBlockQueryFilter(reqLits).isZero() {
			err = r.ScanLexiconFiltered(litPrefix, reqLits, scanFn)
		} else if litPrefix != "" {
			err = r.ScanLexiconPrefix(litPrefix, scanFn)
		} else {
			err = r.ScanLexiconAll(scanFn)
		}
		if err != nil {
			return nil, err
		}
		return planFromExpandedTerms(matched), nil

	case textV3SuffixExpr:
		var matched []TextV3TermInfo
		scanFn := func(info TextV3TermInfo) (bool, error) {
			if strings.HasSuffix(info.Term, e.suffix) {
				matched = append(matched, info)
			}
			return true, nil
		}
		var err error
		if r.hasLexBlockFilter() && e.suffix != "" {
			err = r.ScanLexiconFiltered("", []string{e.suffix}, scanFn)
		} else {
			err = r.ScanLexiconAll(scanFn)
		}
		if err != nil {
			return nil, err
		}
		return planFromExpandedTerms(matched), nil

	case textV3InfixExpr:
		var matched []TextV3TermInfo
		scanFn := func(info TextV3TermInfo) (bool, error) {
			if strings.Contains(info.Term, e.substr) {
				matched = append(matched, info)
			}
			return true, nil
		}
		var err error
		if r.hasLexBlockFilter() && e.substr != "" {
			err = r.ScanLexiconFiltered("", []string{e.substr}, scanFn)
		} else {
			err = r.ScanLexiconAll(scanFn)
		}
		if err != nil {
			return nil, err
		}
		return planFromExpandedTerms(matched), nil

	default:
		return nil, fmt.Errorf("collections: unsupported TextV3Expr %T", expr)
	}
}

func planFromExpandedTerms(terms []TextV3TermInfo) *textV3Plan {
	if len(terms) == 0 {
		return &textV3Plan{kind: textV3PlanEmpty}
	}
	if len(terms) == 1 {
		return &textV3Plan{
			kind: textV3PlanTerm,
			term: terms[0],
			cost: uint64(terms[0].DocFreq),
		}
	}
	var sumCost uint64
	for _, t := range terms {
		sumCost += uint64(t.DocFreq)
	}
	return &textV3Plan{
		kind:  textV3PlanOr,
		cost:  sumCost,
		terms: terms,
	}
}

// regexpLiteralPrefix extracts a guaranteed literal prefix for an anchored
// whole-token pattern ^(?:pattern)$ so TextV3Regexp can seek via
// ScanLexiconPrefix instead of scanning the full lexicon.
func regexpLiteralPrefix(pattern string) (prefix string, exact bool) {
	syn, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return "", false
	}
	syn = syn.Simplify()
	return extractSyntaxLiteralPrefix(syn)
}

func regexpLiteralPrefixAndRequired(pattern string) (prefix string, exact bool, required []string) {
	syn, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return "", false, nil
	}
	syn = syn.Simplify()
	prefix, exact = extractSyntaxLiteralPrefix(syn)
	required = extractSyntaxRequiredLiterals(syn)
	return prefix, exact, required
}

func extractSyntaxLiteralPrefix(re *syntax.Regexp) (string, bool) {
	if re == nil {
		return "", false
	}
	switch re.Op {
	case syntax.OpEmptyMatch:
		return "", true
	case syntax.OpBeginText, syntax.OpBeginLine, syntax.OpEndText, syntax.OpEndLine:
		return "", true
	case syntax.OpLiteral:
		if re.Flags&syntax.FoldCase != 0 {
			return "", false
		}
		if idx := slices.Index(re.Rune, utf8.RuneError); idx >= 0 {
			return string(re.Rune[:idx]), false
		}
		return string(re.Rune), true
	case syntax.OpCapture:
		if len(re.Sub) != 1 {
			return "", false
		}
		return extractSyntaxLiteralPrefix(re.Sub[0])
	case syntax.OpConcat:
		var b strings.Builder
		start := 0
		for start < len(re.Sub) && (re.Sub[start].Op == syntax.OpBeginText || re.Sub[start].Op == syntax.OpBeginLine || re.Sub[start].Op == syntax.OpEmptyMatch) {
			start++
		}
		end := len(re.Sub)
		for end > start && (re.Sub[end-1].Op == syntax.OpEndText || re.Sub[end-1].Op == syntax.OpEndLine || re.Sub[end-1].Op == syntax.OpEmptyMatch) {
			end--
		}
		for i := start; i < end; i++ {
			sub := re.Sub[i]
			// Mid-pattern anchors cannot be treated as exact literals.
			if sub.Op == syntax.OpBeginText || sub.Op == syntax.OpBeginLine || sub.Op == syntax.OpEndText || sub.Op == syntax.OpEndLine {
				return b.String(), false
			}
			p, complete := extractSyntaxLiteralPrefix(sub)
			b.WriteString(p)
			if !complete {
				return b.String(), false
			}
		}
		return b.String(), true
	case syntax.OpAlternate:
		if len(re.Sub) == 0 {
			return "", false
		}
		common, _ := extractSyntaxLiteralPrefix(re.Sub[0])
		if common == "" {
			return "", false
		}
		for _, sub := range re.Sub[1:] {
			p, _ := extractSyntaxLiteralPrefix(sub)
			n := commonPrefixLen(common, p)
			common = common[:n]
			if common == "" {
				return "", false
			}
		}
		return common, false
	case syntax.OpPlus:
		if len(re.Sub) != 1 {
			return "", false
		}
		p, _ := extractSyntaxLiteralPrefix(re.Sub[0])
		return p, false
	default:
		return "", false
	}
}

func sameTextV3PosTerm(a, b TextV3TermInfo) bool {
	return a.PositionsOff == b.PositionsOff && a.PositionsLen == b.PositionsLen && a.DocFreq == b.DocFreq
}

func extractPhraseAndTerms(plan *textV3Plan) (*textV3Plan, []TextV3TermInfo, bool) {
	if plan == nil || plan.kind != textV3PlanAnd || len(plan.children) < 2 {
		return nil, nil, false
	}
	var phrase *textV3Plan
	extraTerms := make([]TextV3TermInfo, 0, len(plan.children)-1)
	for _, ch := range plan.children {
		switch ch.kind {
		case textV3PlanPhrase:
			if phrase != nil {
				return nil, nil, false
			}
			phrase = ch
		case textV3PlanTerm:
			extraTerms = append(extraTerms, ch.term)
		default:
			return nil, nil, false
		}
	}
	if phrase == nil || len(extraTerms) == 0 {
		return nil, nil, false
	}
	return phrase, extraTerms, true
}

func extractPhraseOrTerms(plan *textV3Plan) (*textV3Plan, []TextV3TermInfo, bool) {
	if plan == nil || plan.kind != textV3PlanOr || len(plan.children) < 2 {
		return nil, nil, false
	}
	var phrase *textV3Plan
	orTerms := make([]TextV3TermInfo, 0, len(plan.children)-1)
	for _, ch := range plan.children {
		switch {
		case ch.kind == textV3PlanPhrase:
			if phrase != nil {
				return nil, nil, false
			}
			phrase = ch
		case ch.kind == textV3PlanTerm:
			orTerms = append(orTerms, ch.term)
		case ch.kind == textV3PlanOr && len(ch.terms) > 0 && len(ch.children) == 0:
			orTerms = append(orTerms, ch.terms...)
		default:
			return nil, nil, false
		}
	}
	if phrase == nil || len(orTerms) == 0 {
		return nil, nil, false
	}
	return phrase, orTerms, true
}

func intersectTextV3PhrasePostings(
	phrasePostings []*TextV3PostingIter,
	andPostings []*TextV3PostingIter,
	excludeWords []uint64,
	lo, hi uint32,
	hasUpper bool,
) ([]uint32, [][]int, error) {
	k := len(phrasePostings)
	total := k + len(andPostings)
	if k == 0 {
		return nil, nil, nil
	}
	var allPostings []*TextV3PostingIter
	if len(andPostings) == 0 {
		allPostings = phrasePostings
	} else {
		allPostings = make([]*TextV3PostingIter, total)
		copy(allPostings, phrasePostings)
		copy(allPostings[k:], andPostings)
	}
	order := make([]int, total)
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		di := allPostings[order[i]].DocCount()
		dj := allPostings[order[j]].DocCount()
		if di != dj {
			return di < dj
		}
		return order[i] < order[j]
	})

	driver := allPostings[order[0]]
	var target uint32
	var ok bool
	if lo > 0 {
		target, ok = driver.Advance(lo)
	} else {
		target, ok = driver.Next()
	}
	if !ok {
		return nil, nil, driver.Err()
	}

	initCap := int(driver.DocCount())
	if initCap > 256 {
		initCap = 256
	}
	candDocs := make([]uint32, 0, initCap)
	docIndices := make([][]int, k)
	for i := 0; i < k; i++ {
		docIndices[i] = make([]int, 0, initCap)
	}

	for ok {
		if hasUpper && target >= hi {
			break
		}
		// When evaluating OR(Phrase, Terms), skip any candidate doc already matched
		// by the sibling OR terms before touching the other postings or positions.
		if len(excludeWords) > 0 {
			if w := int(target >> 6); w < len(excludeWords) && (excludeWords[w]&(uint64(1)<<(target&63))) != 0 {
				target, ok = driver.Next()
				continue
			}
		}
		matchedAll := true
		for oi := 1; oi < total; oi++ {
			it := allPostings[order[oi]]
			doc, childOK := it.Advance(target)
			if !childOK {
				if err := it.Err(); err != nil {
					return nil, nil, err
				}
				return candDocs, docIndices, nil
			}
			if doc > target {
				target = doc
				matchedAll = false
				break
			}
		}
		if !matchedAll {
			if hasUpper && target >= hi {
				break
			}
			target, ok = driver.Advance(target)
			continue
		}
		candDocs = append(candDocs, target)
		for i := 0; i < k; i++ {
			docIndices[i] = append(docIndices[i], phrasePostings[i].DocIndex())
		}
		target, ok = driver.Next()
	}
	if err := driver.Err(); err != nil {
		return nil, nil, err
	}
	return candDocs, docIndices, nil
}

func (r *TextV3Reader) execPhraseDirect(plan *textV3Plan, onMatch func(docID uint32) bool) error {
	return r.execPhraseDirectRange(plan, 0, 0, false, onMatch)
}

func (r *TextV3Reader) execPhraseDirectRange(
	plan *textV3Plan,
	lo, hi uint32,
	hasUpper bool,
	onMatch func(docID uint32) bool,
) error {
	k := len(plan.terms)
	if k == 0 {
		return nil
	}
	if k == 1 {
		pit, err := r.ReadPostings(plan.terms[0])
		if err != nil {
			return err
		}
		var docID uint32
		var ok bool
		if lo > 0 {
			docID, ok = pit.Advance(lo)
		} else {
			docID, ok = pit.Next()
		}
		for ok {
			if hasUpper && docID >= hi {
				return nil
			}
			if !onMatch(docID) {
				return nil
			}
			docID, ok = pit.Next()
		}
		return pit.Err()
	}

	postings, err := r.ReadPostingsBatch(plan.terms)
	if err != nil {
		return err
	}
	return r.execPhraseDirectWithPostings(plan, postings, nil, nil, lo, hi, hasUpper, onMatch)
}

func (r *TextV3Reader) execPhraseAndTermsRange(
	phrasePlan *textV3Plan,
	andTerms []TextV3TermInfo,
	lo, hi uint32,
	hasUpper bool,
	onMatch func(docID uint32) bool,
) error {
	k := len(phrasePlan.terms)
	if k == 0 {
		return nil
	}
	allTerms := make([]TextV3TermInfo, 0, k+len(andTerms))
	allTerms = append(allTerms, phrasePlan.terms...)
	allTerms = append(allTerms, andTerms...)
	allPostings, err := r.ReadPostingsBatch(allTerms)
	if err != nil {
		return err
	}
	return r.execPhraseDirectWithPostings(phrasePlan, allPostings[:k], allPostings[k:], nil, lo, hi, hasUpper, onMatch)
}

func (r *TextV3Reader) countPhraseOrTerms(
	phrasePlan *textV3Plan,
	orTerms []TextV3TermInfo,
	opts TextV3ExecOptions,
) (uint64, error) {
	k := len(phrasePlan.terms)
	if k == 0 {
		return 0, nil
	}
	allTerms := make([]TextV3TermInfo, 0, k+len(orTerms))
	allTerms = append(allTerms, phrasePlan.terms...)
	allTerms = append(allTerms, orTerms...)
	allPostings, err := r.ReadPostingsBatch(allTerms)
	if err != nil {
		return 0, err
	}
	orBS := acquireTextV3Bitset(r.docCount - 1)
	defer orBS.release()
	for _, pit := range allPostings[k:] {
		if pit == nil {
			continue
		}
		if err := pit.setBitset(orBS.words); err != nil {
			return 0, err
		}
	}
	orCount := orBS.countOpts(opts)
	var remCount uint64
	err = r.execPhraseDirectWithPostings(
		phrasePlan,
		allPostings[:k],
		nil,
		orBS.words,
		opts.MinDoc,
		opts.MaxDoc,
		opts.hasUpperBound(),
		func(uint32) bool {
			remCount++
			return true
		},
	)
	if err != nil {
		return 0, err
	}
	return orCount + remCount, nil
}

func (r *TextV3Reader) execPhraseDirectWithPostings(
	plan *textV3Plan,
	postings []*TextV3PostingIter,
	andPostings []*TextV3PostingIter,
	excludeWords []uint64,
	lo, hi uint32,
	hasUpper bool,
	onMatch func(docID uint32) bool,
) error {
	k := len(plan.terms)
	if k == 0 {
		return nil
	}

	// Stage 0: Postings-first intersection (including any sibling AND terms and
	// excluding any already-matched OR bitset docs). If 0 candidate docs survive,
	// return immediately with 0 position ReadAt calls.
	candDocs, docIndices, err := intersectTextV3PhrasePostings(postings, andPostings, excludeWords, lo, hi, hasUpper)
	if err != nil || len(candDocs) == 0 {
		return err
	}
	if k == 1 {
		for _, docID := range candDocs {
			if !onMatch(docID) {
				return nil
			}
		}
		return nil
	}

	order := make([]int, k)
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		di := postings[order[i]].DocCount()
		dj := postings[order[j]].DocCount()
		if di != dj {
			return di < dj
		}
		return order[i] < order[j]
	})

	// 2-term fast path: fetch both position lists in parallel (deduped if repeated),
	// reading only the chunks referenced by candDocs when positions are chunked.
	if k == 2 {
		var pos0, pos1 *TextV3PositionIter
		if sameTextV3PosTerm(plan.terms[0], plan.terms[1]) {
			pos0, err = r.ReadPositionsForDocIndices(plan.terms[0], docIndices[0])
			if err != nil {
				return err
			}
			pos1 = pos0
		} else {
			posIters, err := r.ReadPositionsBatchForDocIndices(plan.terms, docIndices)
			if err != nil {
				return err
			}
			pos0, pos1 = posIters[0], posIters[1]
		}
		idx0 := docIndices[0]
		idx1 := docIndices[1]
		slop := plan.slop
		for ci, docID := range candDocs {
			p0, err := pos0.SeekDoc(idx0[ci])
			if err != nil {
				return err
			}
			p1, err := pos1.SeekDoc(idx1[ci])
			if err != nil {
				return err
			}
			if matchTextV3PosPair(p0, p1, 1, slop) {
				if !onMatch(docID) {
					return nil
				}
			}
		}
		return nil
	}

	// Adaptive 1-RTT vs 2-RTT phrase execution for k >= 3:
	// When candidate density is high (len(candDocs) >= rarestDF / 4), Stage 1
	// rarely eliminates all candidates, so fetch all k unique terms' needed
	// position chunks in 1 parallel ReadPositionsBatchForDocIndices call.
	slop := plan.slop
	rarestDF := postings[order[0]].DocCount()
	if uint64(len(candDocs))*4 >= uint64(rarestDF) {
		slotToUnique := make([]int, k)
		uniqueTerms := make([]TextV3TermInfo, 0, k)
		uniqueDocIndices := make([][]int, 0, k)
		for i := 0; i < k; i++ {
			foundDup := -1
			for j, ut := range uniqueTerms {
				if sameTextV3PosTerm(plan.terms[i], ut) {
					foundDup = j
					break
				}
			}
			if foundDup >= 0 {
				slotToUnique[i] = foundDup
			} else {
				slotToUnique[i] = len(uniqueTerms)
				uniqueTerms = append(uniqueTerms, plan.terms[i])
				uniqueDocIndices = append(uniqueDocIndices, docIndices[i])
			}
		}
		uniqueIters, err := r.ReadPositionsBatchForDocIndices(uniqueTerms, uniqueDocIndices)
		if err != nil {
			return err
		}
		posIters := make([]*TextV3PositionIter, k)
		for i := 0; i < k; i++ {
			posIters[i] = uniqueIters[slotToUnique[i]]
		}
		posLists := make([][]uint32, k)
		exactIdx := make([]int, k)
		for ci, docID := range candDocs {
			for t := 0; t < k; t++ {
				pos, err := posIters[t].SeekDoc(docIndices[t][ci])
				if err != nil {
					return err
				}
				posLists[t] = pos
			}
			var matched bool
			if slop == 0 {
				matched = matchTextV3ExactPhrase(posLists, exactIdx)
			} else {
				matched = matchTextV3SlopPhrase(posLists, slop, exactIdx)
			}
			if matched {
				if !onMatch(docID) {
					return nil
				}
			}
		}
		return nil
	}

	// Sparse phrase (len(candDocs) < rarestDF / 4): progressive rarest-pair-first.
	// Stage 1: Fetch positions for ONLY the 2 rarest terms (r0, r1) in parallel
	// and prune candDocs to those where pos[hiIdx] - pos[loIdx] satisfies the
	// exact/slop distance constraint.
	loIdx, hiIdx := order[0], order[1]
	if loIdx > hiIdx {
		loIdx, hiIdx = hiIdx, loIdx
	}
	pairDelta := uint32(hiIdx - loIdx)

	var posLo, posHi *TextV3PositionIter
	if sameTextV3PosTerm(plan.terms[loIdx], plan.terms[hiIdx]) {
		posLo, err = r.ReadPositionsForDocIndices(plan.terms[loIdx], docIndices[loIdx])
		if err != nil {
			return err
		}
		posHi = posLo
	} else {
		pairIters, err := r.ReadPositionsBatchForDocIndices(
			[]TextV3TermInfo{plan.terms[loIdx], plan.terms[hiIdx]},
			[][]int{docIndices[loIdx], docIndices[hiIdx]},
		)
		if err != nil {
			return err
		}
		posLo, posHi = pairIters[0], pairIters[1]
	}

	idxLo := docIndices[loIdx]
	idxHi := docIndices[hiIdx]
	survCap := len(candDocs)
	if survCap > 64 {
		survCap = 64
	}
	surviving := make([]int, 0, survCap)
	for ci := range candDocs {
		pLo, err := posLo.SeekDoc(idxLo[ci])
		if err != nil {
			return err
		}
		pHi, err := posHi.SeekDoc(idxHi[ci])
		if err != nil {
			return err
		}
		if matchTextV3PosPair(pLo, pHi, pairDelta, slop) {
			surviving = append(surviving, ci)
		}
	}
	if len(surviving) == 0 {
		return nil
	}

	// Stage 2: Fetch positions for the remaining k-2 terms in parallel (reusing
	// any already-fetched iterators for repeated terms) ONLY for surviving
	// candidates, and verify the full k-term phrase.
	posIters := make([]*TextV3PositionIter, k)
	posIters[loIdx] = posLo
	posIters[hiIdx] = posHi

	remSlotToUnique := make([]int, k)
	for i := range remSlotToUnique {
		remSlotToUnique[i] = -1
	}
	remTerms := make([]TextV3TermInfo, 0, k-2)
	remFirstSlot := make([]int, 0, k-2)
	for i := 0; i < k; i++ {
		if posIters[i] != nil {
			continue
		}
		if sameTextV3PosTerm(plan.terms[i], plan.terms[loIdx]) {
			posIters[i] = posLo
			continue
		}
		if sameTextV3PosTerm(plan.terms[i], plan.terms[hiIdx]) {
			posIters[i] = posHi
			continue
		}
		foundDup := -1
		for j, rt := range remTerms {
			if sameTextV3PosTerm(plan.terms[i], rt) {
				foundDup = j
				break
			}
		}
		if foundDup >= 0 {
			remSlotToUnique[i] = foundDup
		} else {
			remSlotToUnique[i] = len(remTerms)
			remTerms = append(remTerms, plan.terms[i])
			remFirstSlot = append(remFirstSlot, i)
		}
	}
	if len(remTerms) > 0 {
		remDocIndices := make([][]int, len(remTerms))
		for u, slot := range remFirstSlot {
			slotIndices := docIndices[slot]
			survIdx := make([]int, len(surviving))
			for j, ci := range surviving {
				survIdx[j] = slotIndices[ci]
			}
			remDocIndices[u] = survIdx
		}
		remIters, err := r.ReadPositionsBatchForDocIndices(remTerms, remDocIndices)
		if err != nil {
			return err
		}
		for i := 0; i < k; i++ {
			if u := remSlotToUnique[i]; u >= 0 {
				posIters[i] = remIters[u]
			}
		}
	}

	posLo.Reset()
	if posHi != posLo {
		posHi.Reset()
	}

	posLists := make([][]uint32, k)
	exactIdx := make([]int, k)
	for _, ci := range surviving {
		for t := 0; t < k; t++ {
			pos, err := posIters[t].SeekDoc(docIndices[t][ci])
			if err != nil {
				return err
			}
			posLists[t] = pos
		}
		var matched bool
		if slop == 0 {
			matched = matchTextV3ExactPhrase(posLists, exactIdx)
		} else {
			matched = matchTextV3SlopPhrase(posLists, slop, exactIdx)
		}
		if matched {
			if !onMatch(candDocs[ci]) {
				return nil
			}
		}
	}
	return nil
}

func allTermPlans(plans []*textV3Plan) bool {
	if len(plans) < 2 {
		return false
	}
	for _, ch := range plans {
		if ch.kind != textV3PlanTerm {
			return false
		}
	}
	return true
}

func extractTermList(plan *textV3Plan) ([]TextV3TermInfo, bool) {
	if plan == nil {
		return nil, false
	}
	switch plan.kind {
	case textV3PlanTerm:
		return []TextV3TermInfo{plan.term}, true
	case textV3PlanOr:
		if len(plan.terms) > 0 && len(plan.children) == 0 {
			return plan.terms, true
		}
	}
	return nil, false
}

func (r *TextV3Reader) materializePlanBitset(plan *textV3Plan) (*textV3Bitset, error) {
	if r.docCount == 0 {
		return &textV3Bitset{}, nil
	}
	bs := newTextV3Bitset(r.docCount - 1)
	if plan == nil || plan.kind == textV3PlanEmpty {
		return bs, nil
	}
	switch plan.kind {
	case textV3PlanMatchAll:
		bs.setRange(0, r.docCount)
		return bs, nil
	case textV3PlanTerm:
		pit, err := r.ReadPostings(plan.term)
		if err != nil {
			return nil, err
		}
		if err := pit.setBitset(bs.words); err != nil {
			return nil, err
		}
		return bs, nil
	case textV3PlanOr:
		if len(plan.terms) > 0 && len(plan.children) == 0 {
			pits, err := r.ReadPostingsBatch(plan.terms)
			if err != nil {
				return nil, err
			}
			for _, pit := range pits {
				if err := pit.setBitset(bs.words); err != nil {
					return nil, err
				}
			}
			return bs, nil
		}
	case textV3PlanNot:
		incBS, err := r.materializePlanBitset(plan.include)
		if err != nil {
			return nil, err
		}
		excBS, err := r.materializePlanBitset(plan.exclude)
		if err != nil {
			return nil, err
		}
		incBS.andNot(excBS)
		return incBS, nil
	}

	it, err := r.materializePlan(plan, false)
	if err != nil {
		return nil, err
	}
	for {
		doc, ok := it.Next()
		if !ok {
			if err := it.Err(); err != nil {
				return nil, err
			}
			break
		}
		bs.set(doc)
	}
	return bs, nil
}

func (r *TextV3Reader) countNotBitset(plan *textV3Plan, opts TextV3ExecOptions) (uint64, error) {
	incTerms, incOK := extractTermList(plan.include)
	excTerms, excOK := extractTermList(plan.exclude)

	var incBS, excBS *textV3Bitset
	if incOK && excOK {
		allTerms := make([]TextV3TermInfo, 0, len(incTerms)+len(excTerms))
		allTerms = append(allTerms, incTerms...)
		allTerms = append(allTerms, excTerms...)
		pits, err := r.ReadPostingsBatch(allTerms)
		if err != nil {
			return 0, err
		}
		incBS = acquireTextV3Bitset(r.docCount - 1)
		defer incBS.release()
		excBS = acquireTextV3Bitset(r.docCount - 1)
		defer excBS.release()
		for _, pit := range pits[:len(incTerms)] {
			if err := pit.setBitset(incBS.words); err != nil {
				return 0, err
			}
		}
		for _, pit := range pits[len(incTerms):] {
			if err := pit.setBitset(excBS.words); err != nil {
				return 0, err
			}
		}
	} else {
		var err error
		incBS, err = r.materializePlanBitset(plan.include)
		if err != nil {
			return 0, err
		}
		defer incBS.release()
		excBS, err = r.materializePlanBitset(plan.exclude)
		if err != nil {
			return 0, err
		}
		defer excBS.release()
	}

	if opts.MinDoc == 0 && !opts.hasUpperBound() {
		return incBS.countAndNot(excBS), nil
	}
	hi := r.docCount
	if opts.hasUpperBound() && opts.MaxDoc < hi {
		hi = opts.MaxDoc
	}
	return incBS.countAndNotRange(excBS, opts.MinDoc, hi), nil
}

func (r *TextV3Reader) countOr2Terms(terms []TextV3TermInfo, opts TextV3ExecOptions) (uint64, error) {
	pits, err := r.ReadPostingsBatch(terms)
	if err != nil {
		return 0, err
	}
	a, b := pits[0], pits[1]
	hasUpper := opts.hasUpperBound()
	maxDoc := opts.MaxDoc

	var aDoc, bDoc uint32
	var aOk, bOk bool
	if opts.MinDoc > 0 {
		aDoc, aOk = a.Advance(opts.MinDoc)
		bDoc, bOk = b.Advance(opts.MinDoc)
	} else {
		aDoc, aOk = a.Next()
		bDoc, bOk = b.Next()
	}
	if !aOk && a.Err() != nil {
		return 0, a.Err()
	}
	if !bOk && b.Err() != nil {
		return 0, b.Err()
	}

	var count uint64
	for aOk || bOk {
		var cur uint32
		if aOk && (!bOk || aDoc <= bDoc) {
			cur = aDoc
		} else {
			cur = bDoc
		}
		if hasUpper && cur >= maxDoc {
			break
		}
		count++
		if aOk && aDoc == cur {
			aDoc, aOk = a.Next()
			if !aOk && a.Err() != nil {
				return 0, a.Err()
			}
		}
		if bOk && bDoc == cur {
			bDoc, bOk = b.Next()
			if !bOk && b.Err() != nil {
				return 0, b.Err()
			}
		}
	}
	return count, nil
}

func (r *TextV3Reader) countAllTermAnd(plan *textV3Plan, opts TextV3ExecOptions) (uint64, error) {
	termInfos := make([]TextV3TermInfo, len(plan.children))
	for i, ch := range plan.children {
		termInfos[i] = ch.term
	}
	pits, err := r.ReadPostingsBatch(termInfos)
	if err != nil {
		return 0, err
	}
	sort.SliceStable(pits, func(i, j int) bool {
		return pits[i].DocCount() < pits[j].DocCount()
	})
	if len(pits) == 0 || pits[0] == nil || pits[0].DocCount() == 0 {
		return 0, nil
	}

	// Dense high-frequency AND: pooled bitset intersection beats per-doc Advance.
	if shouldUseDenseAndBitset(r.docCount, len(pits), pits[0].DocCount()) {
		acc := acquireTextV3Bitset(r.docCount - 1)
		defer acc.release()
		if err := pits[0].setBitset(acc.words); err != nil {
			return 0, err
		}
		tmp := acquireTextV3Bitset(r.docCount - 1)
		defer tmp.release()
		for i := 1; i < len(pits); i++ {
			clear(tmp.words)
			if err := pits[i].setBitset(tmp.words); err != nil {
				return 0, err
			}
			acc.and(tmp)
		}
		return acc.countOpts(opts), nil
	}

	// Sparse-driver AND: tight concrete *TextV3PostingIter leapfrog loop (zero
	// interface dispatch).
	driver := pits[0]
	hasUpper := opts.hasUpperBound()
	maxDoc := opts.MaxDoc

	var cand uint32
	var ok bool
	if opts.MinDoc > 0 {
		cand, ok = driver.Advance(opts.MinDoc)
	} else {
		cand, ok = driver.Next()
	}

	var count uint64
	for ok {
		if hasUpper && cand >= maxDoc {
			return count, nil
		}
		matchedAll := true
		for i := 1; i < len(pits); i++ {
			doc, childOK := pits[i].Advance(cand)
			if !childOK {
				if err := pits[i].Err(); err != nil {
					return 0, err
				}
				return count, nil
			}
			if doc > cand {
				cand = doc
				matchedAll = false
				break
			}
		}
		if matchedAll {
			count++
			cand, ok = driver.Next()
		} else {
			if hasUpper && cand >= maxDoc {
				return count, nil
			}
			cand, ok = driver.Advance(cand)
		}
	}
	if err := driver.Err(); err != nil {
		return 0, err
	}
	return count, nil
}

func (r *TextV3Reader) countMinMatch2Bitset(plan *textV3Plan, opts TextV3ExecOptions) (uint64, error) {
	termInfos := make([]TextV3TermInfo, len(plan.children))
	for i, ch := range plan.children {
		termInfos[i] = ch.term
	}
	pits, err := r.ReadPostingsBatch(termInfos)
	if err != nil {
		return 0, err
	}
	seen1 := acquireTextV3Bitset(r.docCount - 1)
	defer seen1.release()
	seen2 := acquireTextV3Bitset(r.docCount - 1)
	defer seen2.release()
	for _, pit := range pits {
		if err := pit.addMinMatch2Bitsets(seen1.words, seen2.words); err != nil {
			return 0, err
		}
	}
	return seen2.countOpts(opts), nil
}

func (r *TextV3Reader) canUseBitsetForOr(plan *textV3Plan, earlyExit bool) bool {
	if earlyExit || plan.kind != textV3PlanOr {
		return false
	}
	dc := r.DocCount()
	if dc == 0 || dc > textV3BitsetMaxDocs {
		return false
	}
	n := len(plan.terms) + len(plan.children)
	return n >= 4 || plan.cost >= uint64(dc)/8
}

func (r *TextV3Reader) buildOrBitset(plan *textV3Plan, pooled bool) (*textV3Bitset, bool, error) {
	allocBS := newTextV3Bitset
	if pooled {
		allocBS = acquireTextV3Bitset
	}
	if len(plan.terms) > 0 && len(plan.children) == 0 {
		iters, err := r.ReadPostingsBatch(plan.terms)
		if err != nil {
			return nil, false, err
		}
		var maxDoc uint32
		for _, pit := range iters {
			if pit == nil {
				continue
			}
			if m := pit.maxDocID(); m > maxDoc {
				maxDoc = m
			}
		}
		if maxDoc >= textV3BitsetMaxDocs {
			return nil, false, nil
		}
		bs := allocBS(maxDoc)
		for _, pit := range iters {
			if pit == nil {
				continue
			}
			if err := pit.setBitset(bs.words); err != nil {
				bs.release()
				return nil, false, err
			}
		}
		return bs, true, nil
	}

	// Mixed child plans: only materialize if docCount is bounded and every child
	// yields docIDs < textV3BitsetMaxDocs.
	maxDoc := r.DocCount()
	if maxDoc == 0 || maxDoc > textV3BitsetMaxDocs {
		return nil, false, nil
	}
	iters, err := r.materializePlanSlice(plan.children, false)
	if err != nil {
		return nil, false, err
	}
	bs := allocBS(maxDoc - 1)
	for _, it := range iters {
		for {
			doc, ok := it.Next()
			if !ok {
				if err := it.Err(); err != nil {
					bs.release()
					return nil, false, err
				}
				break
			}
			if doc > bs.maxDoc {
				if doc >= textV3BitsetMaxDocs {
					bs.release()
					return nil, false, nil
				}
				bs.grow(doc)
			}
			bs.set(doc)
		}
	}
	return bs, true, nil
}

func (r *TextV3Reader) materializePlanSlice(plans []*textV3Plan, earlyExit bool) ([]textV3DocIter, error) {
	iters := make([]textV3DocIter, len(plans))
	var termInfos []TextV3TermInfo
	var termSlots []int
	for i, ch := range plans {
		if ch.kind == textV3PlanTerm {
			termInfos = append(termInfos, ch.term)
			termSlots = append(termSlots, i)
		}
	}
	if len(termInfos) >= 2 {
		pits, err := r.ReadPostingsBatch(termInfos)
		if err != nil {
			return nil, err
		}
		for k, slot := range termSlots {
			if pits[k] == nil {
				iters[slot] = textV3EmptyIter{}
			} else {
				iters[slot] = &textV3PostingDocIter{it: pits[k]}
			}
		}
	} else if len(termInfos) == 1 {
		pit, err := r.ReadPostings(termInfos[0])
		if err != nil {
			return nil, err
		}
		iters[termSlots[0]] = &textV3PostingDocIter{it: pit}
	}
	for i, ch := range plans {
		if iters[i] != nil {
			continue
		}
		it, err := r.materializePlan(ch, earlyExit)
		if err != nil {
			return nil, err
		}
		iters[i] = it
	}
	return iters, nil
}

func (r *TextV3Reader) materializePlan(plan *textV3Plan, earlyExit bool) (textV3DocIter, error) {
	switch plan.kind {
	case textV3PlanEmpty:
		return textV3EmptyIter{}, nil

	case textV3PlanMatchAll:
		return &textV3RangeIter{end: r.DocCount()}, nil

	case textV3PlanTerm:
		pit, err := r.ReadPostings(plan.term)
		if err != nil {
			return nil, err
		}
		return &textV3PostingDocIter{it: pit}, nil

	case textV3PlanAnd:
		iters, err := r.materializePlanSlice(plan.children, earlyExit)
		if err != nil {
			return nil, err
		}
		sort.SliceStable(iters, func(i, j int) bool {
			return iters[i].Cost() < iters[j].Cost()
		})
		return &textV3AndIter{children: iters}, nil

	case textV3PlanOr:
		if r.canUseBitsetForOr(plan, earlyExit) {
			bs, ok, err := r.buildOrBitset(plan, false)
			if err != nil {
				return nil, err
			}
			if ok {
				return bs.iter(), nil
			}
		}
		if len(plan.terms) > 0 && len(plan.children) == 0 {
			pits, err := r.ReadPostingsBatch(plan.terms)
			if err != nil {
				return nil, err
			}
			if len(pits) == 2 {
				return &textV3Or2Iter{
					a: &textV3PostingDocIter{it: pits[0]},
					b: &textV3PostingDocIter{it: pits[1]},
				}, nil
			}
			iters := make([]textV3DocIter, len(pits))
			for i, pit := range pits {
				if pit == nil {
					iters[i] = textV3EmptyIter{}
				} else {
					iters[i] = &textV3PostingDocIter{it: pit}
				}
			}
			return newTextV3OrHeapIter(iters), nil
		}
		iters, err := r.materializePlanSlice(plan.children, earlyExit)
		if err != nil {
			return nil, err
		}
		if len(iters) == 2 {
			return &textV3Or2Iter{a: iters[0], b: iters[1]}, nil
		}
		return newTextV3OrHeapIter(iters), nil

	case textV3PlanNot:
		iters, err := r.materializePlanSlice([]*textV3Plan{plan.include, plan.exclude}, earlyExit)
		if err != nil {
			return nil, err
		}
		return &textV3NotIter{include: iters[0], exclude: iters[1]}, nil

	case textV3PlanMinMatch:
		iters, err := r.materializePlanSlice(plan.children, earlyExit)
		if err != nil {
			return nil, err
		}
		return newTextV3MinMatchIter(plan.minMatch, iters), nil

	case textV3PlanPhrase:
		postings, err := r.ReadPostingsBatch(plan.terms)
		if err != nil {
			return nil, err
		}
		return newTextV3LazyPhraseIter(r, plan.terms, postings, plan.slop), nil

	default:
		return textV3EmptyIter{}, nil
	}
}

// maxDocID returns the highest docID in the posting list in O(1) from the
// block metadata table.
func (it *TextV3PostingIter) maxDocID() uint32 {
	if it == nil || it.numBlocks == 0 {
		return 0
	}
	maxDoc, _, _ := it.blockMeta(it.numBlocks - 1)
	return maxDoc
}

// --- Internal Streaming Document Iterators ---

type textV3DocIter interface {
	Next() (uint32, bool)
	Advance(target uint32) (uint32, bool)
	Err() error
	Cost() uint64
	Reset()
}

type textV3EmptyIter struct{}

func (textV3EmptyIter) Next() (uint32, bool)          { return 0, false }
func (textV3EmptyIter) Advance(uint32) (uint32, bool) { return 0, false }
func (textV3EmptyIter) Err() error                    { return nil }
func (textV3EmptyIter) Cost() uint64                  { return 0 }
func (textV3EmptyIter) Reset()                        {}

type textV3PostingDocIter struct {
	it *TextV3PostingIter
}

func (p *textV3PostingDocIter) Next() (uint32, bool)            { return p.it.Next() }
func (p *textV3PostingDocIter) Advance(t uint32) (uint32, bool) { return p.it.Advance(t) }
func (p *textV3PostingDocIter) Err() error                      { return p.it.Err() }
func (p *textV3PostingDocIter) Cost() uint64                    { return uint64(p.it.DocCount()) }
func (p *textV3PostingDocIter) Reset()                          { p.it.Reset() }

type textV3RangeIter struct {
	end       uint32
	cur       uint32
	valid     bool
	exhausted bool
}

func (r *textV3RangeIter) Next() (uint32, bool) {
	if r.exhausted || r.end == 0 {
		return 0, false
	}
	if !r.valid {
		r.cur = 0
		r.valid = true
		return 0, true
	}
	if r.cur+1 >= r.end || r.cur == ^uint32(0) {
		r.valid = false
		r.exhausted = true
		return 0, false
	}
	r.cur++
	return r.cur, true
}

func (r *textV3RangeIter) Advance(target uint32) (uint32, bool) {
	if r.exhausted || r.end == 0 {
		return 0, false
	}
	if r.valid && r.cur >= target {
		return r.cur, true
	}
	if target >= r.end {
		r.valid = false
		r.exhausted = true
		return 0, false
	}
	r.cur = target
	r.valid = true
	return r.cur, true
}

func (r *textV3RangeIter) Err() error   { return nil }
func (r *textV3RangeIter) Cost() uint64 { return uint64(r.end) }
func (r *textV3RangeIter) Reset() {
	r.cur = 0
	r.valid = false
	r.exhausted = false
}

// --- AND Iterator (rarest-first block-skipping intersection) ---

type textV3AndIter struct {
	children  []textV3DocIter
	curDoc    uint32
	valid     bool
	exhausted bool
	err       error
}

func (a *textV3AndIter) alignFrom(cand uint32, ok bool) (uint32, bool) {
	driver := a.children[0]
	for ok {
		matchedAll := true
		for i := 1; i < len(a.children); i++ {
			doc, childOK := a.children[i].Advance(cand)
			if !childOK {
				a.err = a.children[i].Err()
				a.valid = false
				a.exhausted = true
				return 0, false
			}
			if doc > cand {
				cand = doc
				matchedAll = false
				break
			}
		}
		if matchedAll {
			a.curDoc = cand
			a.valid = true
			return cand, true
		}
		cand, ok = driver.Advance(cand)
	}
	a.err = driver.Err()
	a.valid = false
	a.exhausted = true
	return 0, false
}

func (a *textV3AndIter) Next() (uint32, bool) {
	if a.exhausted {
		return 0, false
	}
	cand, ok := a.children[0].Next()
	return a.alignFrom(cand, ok)
}

func (a *textV3AndIter) Advance(target uint32) (uint32, bool) {
	if a.exhausted {
		return 0, false
	}
	if a.valid && a.curDoc >= target {
		return a.curDoc, true
	}
	cand, ok := a.children[0].Advance(target)
	return a.alignFrom(cand, ok)
}

func (a *textV3AndIter) Err() error   { return a.err }
func (a *textV3AndIter) Cost() uint64 { return a.children[0].Cost() }
func (a *textV3AndIter) Reset() {
	for _, ch := range a.children {
		ch.Reset()
	}
	a.curDoc = 0
	a.valid = false
	a.exhausted = false
	a.err = nil
}

// --- 2-way OR Iterator ---

type textV3Or2Iter struct {
	a, b      textV3DocIter
	aDoc      uint32
	bDoc      uint32
	aOk       bool
	bOk       bool
	primed    bool
	curDoc    uint32
	valid     bool
	exhausted bool
	err       error
}

func (o *textV3Or2Iter) pickMin() (uint32, bool) {
	if !o.aOk && !o.bOk {
		o.valid = false
		o.exhausted = true
		return 0, false
	}
	if o.aOk && (!o.bOk || o.aDoc <= o.bDoc) {
		o.curDoc = o.aDoc
	} else {
		o.curDoc = o.bDoc
	}
	o.valid = true
	return o.curDoc, true
}

func (o *textV3Or2Iter) Next() (uint32, bool) {
	if o.exhausted {
		return 0, false
	}
	if !o.primed {
		o.aDoc, o.aOk = o.a.Next()
		if !o.aOk && o.a.Err() != nil {
			o.err = o.a.Err()
			o.exhausted = true
			return 0, false
		}
		o.bDoc, o.bOk = o.b.Next()
		if !o.bOk && o.b.Err() != nil {
			o.err = o.b.Err()
			o.exhausted = true
			return 0, false
		}
		o.primed = true
		return o.pickMin()
	}
	if o.valid {
		if o.aOk && o.aDoc == o.curDoc {
			o.aDoc, o.aOk = o.a.Next()
			if !o.aOk && o.a.Err() != nil {
				o.err = o.a.Err()
				o.valid = false
				o.exhausted = true
				return 0, false
			}
		}
		if o.bOk && o.bDoc == o.curDoc {
			o.bDoc, o.bOk = o.b.Next()
			if !o.bOk && o.b.Err() != nil {
				o.err = o.b.Err()
				o.valid = false
				o.exhausted = true
				return 0, false
			}
		}
	}
	return o.pickMin()
}

func (o *textV3Or2Iter) Advance(target uint32) (uint32, bool) {
	if o.exhausted {
		return 0, false
	}
	if o.valid && o.curDoc >= target {
		return o.curDoc, true
	}
	if !o.primed {
		o.aDoc, o.aOk = o.a.Advance(target)
		if !o.aOk && o.a.Err() != nil {
			o.err = o.a.Err()
			o.exhausted = true
			return 0, false
		}
		o.bDoc, o.bOk = o.b.Advance(target)
		if !o.bOk && o.b.Err() != nil {
			o.err = o.b.Err()
			o.exhausted = true
			return 0, false
		}
		o.primed = true
		return o.pickMin()
	}
	if o.aOk && o.aDoc < target {
		o.aDoc, o.aOk = o.a.Advance(target)
		if !o.aOk && o.a.Err() != nil {
			o.err = o.a.Err()
			o.valid = false
			o.exhausted = true
			return 0, false
		}
	}
	if o.bOk && o.bDoc < target {
		o.bDoc, o.bOk = o.b.Advance(target)
		if !o.bOk && o.b.Err() != nil {
			o.err = o.b.Err()
			o.valid = false
			o.exhausted = true
			return 0, false
		}
	}
	return o.pickMin()
}

func (o *textV3Or2Iter) Err() error   { return o.err }
func (o *textV3Or2Iter) Cost() uint64 { return o.a.Cost() + o.b.Cost() }
func (o *textV3Or2Iter) Reset() {
	o.a.Reset()
	o.b.Reset()
	o.aDoc, o.bDoc = 0, 0
	o.aOk, o.bOk = false, false
	o.primed = false
	o.curDoc = 0
	o.valid = false
	o.exhausted = false
	o.err = nil
}

// --- K-way Min-Heap OR Iterator ---

type orHeapEntry struct {
	doc uint32
	it  textV3DocIter
}

type textV3OrHeapIter struct {
	all       []textV3DocIter
	heap      []orHeapEntry
	cost      uint64
	primed    bool
	curDoc    uint32
	valid     bool
	exhausted bool
	err       error
}

func newTextV3OrHeapIter(iters []textV3DocIter) *textV3OrHeapIter {
	var cost uint64
	for _, it := range iters {
		cost += it.Cost()
	}
	return &textV3OrHeapIter{
		all:  iters,
		heap: make([]orHeapEntry, 0, len(iters)),
		cost: cost,
	}
}

func (o *textV3OrHeapIter) heapify() {
	for i := len(o.heap)/2 - 1; i >= 0; i-- {
		o.siftDown(i)
	}
}

func (o *textV3OrHeapIter) siftDown(i int) {
	n := len(o.heap)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		sm := l
		if r := l + 1; r < n && o.heap[r].doc < o.heap[l].doc {
			sm = r
		}
		if o.heap[i].doc <= o.heap[sm].doc {
			break
		}
		o.heap[i], o.heap[sm] = o.heap[sm], o.heap[i]
		i = sm
	}
}

func (o *textV3OrHeapIter) popRoot() {
	last := len(o.heap) - 1
	o.heap[0] = o.heap[last]
	o.heap = o.heap[:last]
	if len(o.heap) > 0 {
		o.siftDown(0)
	}
}

func (o *textV3OrHeapIter) Next() (uint32, bool) {
	if o.exhausted {
		return 0, false
	}
	if !o.primed {
		o.heap = o.heap[:0]
		for _, it := range o.all {
			doc, ok := it.Next()
			if !ok {
				if err := it.Err(); err != nil {
					o.err = err
					o.exhausted = true
					return 0, false
				}
				continue
			}
			o.heap = append(o.heap, orHeapEntry{doc: doc, it: it})
		}
		o.heapify()
		o.primed = true
	} else if o.valid {
		for len(o.heap) > 0 && o.heap[0].doc == o.curDoc {
			doc, ok := o.heap[0].it.Next()
			if !ok {
				if err := o.heap[0].it.Err(); err != nil {
					o.err = err
					o.valid = false
					o.exhausted = true
					return 0, false
				}
				o.popRoot()
			} else {
				o.heap[0].doc = doc
				o.siftDown(0)
			}
		}
	}
	if len(o.heap) == 0 {
		o.valid = false
		o.exhausted = true
		return 0, false
	}
	o.curDoc = o.heap[0].doc
	o.valid = true
	return o.curDoc, true
}

func (o *textV3OrHeapIter) Advance(target uint32) (uint32, bool) {
	if o.exhausted {
		return 0, false
	}
	if o.valid && o.curDoc >= target {
		return o.curDoc, true
	}
	if !o.primed {
		o.heap = o.heap[:0]
		for _, it := range o.all {
			doc, ok := it.Advance(target)
			if !ok {
				if err := it.Err(); err != nil {
					o.err = err
					o.exhausted = true
					return 0, false
				}
				continue
			}
			o.heap = append(o.heap, orHeapEntry{doc: doc, it: it})
		}
		o.heapify()
		o.primed = true
	} else {
		for len(o.heap) > 0 && o.heap[0].doc < target {
			doc, ok := o.heap[0].it.Advance(target)
			if !ok {
				if err := o.heap[0].it.Err(); err != nil {
					o.err = err
					o.valid = false
					o.exhausted = true
					return 0, false
				}
				o.popRoot()
			} else {
				o.heap[0].doc = doc
				o.siftDown(0)
			}
		}
	}
	if len(o.heap) == 0 {
		o.valid = false
		o.exhausted = true
		return 0, false
	}
	o.curDoc = o.heap[0].doc
	o.valid = true
	return o.curDoc, true
}

func (o *textV3OrHeapIter) Err() error   { return o.err }
func (o *textV3OrHeapIter) Cost() uint64 { return o.cost }
func (o *textV3OrHeapIter) Reset() {
	for _, it := range o.all {
		it.Reset()
	}
	o.heap = o.heap[:0]
	o.primed = false
	o.curDoc = 0
	o.valid = false
	o.exhausted = false
	o.err = nil
}

// --- NOT Iterator (include AND NOT exclude) ---

type textV3NotIter struct {
	include      textV3DocIter
	exclude      textV3DocIter
	excDoc       uint32
	excValid     bool
	excExhausted bool
	curDoc       uint32
	valid        bool
	exhausted    bool
	err          error
}

func (n *textV3NotIter) skipExcluded(doc uint32, ok bool) (uint32, bool) {
	for ok {
		if !n.excExhausted && (!n.excValid || n.excDoc < doc) {
			ed, eok := n.exclude.Advance(doc)
			if !eok {
				if err := n.exclude.Err(); err != nil {
					n.err = err
					n.valid = false
					n.exhausted = true
					return 0, false
				}
				n.excValid = false
				n.excExhausted = true
			} else {
				n.excDoc = ed
				n.excValid = true
			}
		}
		if n.excValid && n.excDoc == doc {
			doc, ok = n.include.Next()
			continue
		}
		n.curDoc = doc
		n.valid = true
		return doc, true
	}
	n.err = n.include.Err()
	n.valid = false
	n.exhausted = true
	return 0, false
}

func (n *textV3NotIter) Next() (uint32, bool) {
	if n.exhausted {
		return 0, false
	}
	doc, ok := n.include.Next()
	return n.skipExcluded(doc, ok)
}

func (n *textV3NotIter) Advance(target uint32) (uint32, bool) {
	if n.exhausted {
		return 0, false
	}
	if n.valid && n.curDoc >= target {
		return n.curDoc, true
	}
	doc, ok := n.include.Advance(target)
	return n.skipExcluded(doc, ok)
}

func (n *textV3NotIter) Err() error   { return n.err }
func (n *textV3NotIter) Cost() uint64 { return n.include.Cost() }
func (n *textV3NotIter) Reset() {
	n.include.Reset()
	n.exclude.Reset()
	n.excDoc = 0
	n.excValid = false
	n.excExhausted = false
	n.curDoc = 0
	n.valid = false
	n.exhausted = false
	n.err = nil
}

// --- MinMatch Iterator (leapfrog block-skipping >= M of N) ---

type minMatchEntry struct {
	doc uint32
	it  textV3DocIter
}

type textV3MinMatchIter struct {
	all       []textV3DocIter
	active    []minMatchEntry
	minMatch  int
	cost      uint64
	primed    bool
	curDoc    uint32
	valid     bool
	exhausted bool
	err       error
}

func newTextV3MinMatchIter(minMatch int, iters []textV3DocIter) *textV3MinMatchIter {
	var cost uint64
	for _, it := range iters {
		cost += it.Cost()
	}
	return &textV3MinMatchIter{
		all:      iters,
		active:   make([]minMatchEntry, 0, len(iters)),
		minMatch: minMatch,
		cost:     cost,
	}
}

func sortMinMatchEntries(entries []minMatchEntry) {
	if len(entries) <= 16 {
		for i := 1; i < len(entries); i++ {
			cur := entries[i]
			j := i - 1
			for j >= 0 && entries[j].doc > cur.doc {
				entries[j+1] = entries[j]
				j--
			}
			entries[j+1] = cur
		}
		return
	}
	slices.SortFunc(entries, func(a, b minMatchEntry) int {
		if a.doc < b.doc {
			return -1
		}
		if a.doc > b.doc {
			return 1
		}
		return 0
	})
}

func (m *textV3MinMatchIter) prime(target uint32, hasTarget bool) bool {
	m.active = m.active[:0]
	for _, it := range m.all {
		var doc uint32
		var ok bool
		if hasTarget {
			doc, ok = it.Advance(target)
		} else {
			doc, ok = it.Next()
		}
		if !ok {
			if err := it.Err(); err != nil {
				m.err = err
				m.exhausted = true
				return false
			}
			continue
		}
		m.active = append(m.active, minMatchEntry{doc: doc, it: it})
	}
	m.primed = true
	return true
}

func (m *textV3MinMatchIter) findAtLeast(target uint32, hasTarget bool) (uint32, bool) {
	if !m.primed {
		if !m.prime(target, hasTarget) {
			return 0, false
		}
	}
	for {
		if len(m.active) < m.minMatch {
			m.valid = false
			m.exhausted = true
			return 0, false
		}
		sortMinMatchEntries(m.active)
		pivot := m.active[m.minMatch-1].doc
		if hasTarget && target > pivot {
			pivot = target
		}
		if m.active[0].doc == pivot {
			m.curDoc = pivot
			m.valid = true
			return pivot, true
		}
		// Advance every entry strictly behind pivot via block-skipping Advance.
		w := 0
		for i := 0; i < len(m.active); i++ {
			e := m.active[i]
			if e.doc < pivot {
				doc, ok := e.it.Advance(pivot)
				if !ok {
					if err := e.it.Err(); err != nil {
						m.err = err
						m.valid = false
						m.exhausted = true
						return 0, false
					}
					continue
				}
				e.doc = doc
			}
			m.active[w] = e
			w++
		}
		m.active = m.active[:w]
	}
}

func (m *textV3MinMatchIter) Next() (uint32, bool) {
	if m.exhausted {
		return 0, false
	}
	if m.valid {
		w := 0
		for i := 0; i < len(m.active); i++ {
			e := m.active[i]
			if e.doc == m.curDoc {
				doc, ok := e.it.Next()
				if !ok {
					if err := e.it.Err(); err != nil {
						m.err = err
						m.valid = false
						m.exhausted = true
						return 0, false
					}
					continue
				}
				e.doc = doc
			}
			m.active[w] = e
			w++
		}
		m.active = m.active[:w]
		m.valid = false
	}
	return m.findAtLeast(0, false)
}

func (m *textV3MinMatchIter) Advance(target uint32) (uint32, bool) {
	if m.exhausted {
		return 0, false
	}
	if m.valid && m.curDoc >= target {
		return m.curDoc, true
	}
	m.valid = false
	return m.findAtLeast(target, true)
}

func (m *textV3MinMatchIter) Err() error   { return m.err }
func (m *textV3MinMatchIter) Cost() uint64 { return m.cost }
func (m *textV3MinMatchIter) Reset() {
	for _, it := range m.all {
		it.Reset()
	}
	m.active = m.active[:0]
	m.primed = false
	m.curDoc = 0
	m.valid = false
	m.exhausted = false
	m.err = nil
}

// --- Composable Streaming Phrase Iterator (with Advance block skipping) ---

type textV3PhraseIter struct {
	reader     *TextV3Reader
	terms      []TextV3TermInfo
	postings   []*TextV3PostingIter
	positions  []*TextV3PositionIter
	order      []int
	pairLo     int
	pairHi     int
	pairDelta  uint32
	pairLoaded bool
	allLoaded  bool
	maxSlop    int
	posLists   [][]uint32
	exactIdx   []int

	curDoc    uint32
	valid     bool
	exhausted bool
	err       error
}

func newTextV3LazyPhraseIter(reader *TextV3Reader, terms []TextV3TermInfo, postings []*TextV3PostingIter, maxSlop int) *textV3PhraseIter {
	k := len(postings)
	order := make([]int, k)
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		di := postings[order[i]].DocCount()
		dj := postings[order[j]].DocCount()
		if di != dj {
			return di < dj
		}
		return order[i] < order[j]
	})
	var pairLo, pairHi int
	var pairDelta uint32
	if k >= 2 {
		pairLo, pairHi = order[0], order[1]
		if pairLo > pairHi {
			pairLo, pairHi = pairHi, pairLo
		}
		pairDelta = uint32(pairHi - pairLo)
	}
	return &textV3PhraseIter{
		reader:    reader,
		terms:     terms,
		postings:  postings,
		order:     order,
		pairLo:    pairLo,
		pairHi:    pairHi,
		pairDelta: pairDelta,
		maxSlop:   maxSlop,
		posLists:  make([][]uint32, k),
		exactIdx:  make([]int, k),
	}
}

func (p *textV3PhraseIter) loadPairPositions() error {
	k := len(p.terms)
	if p.positions == nil {
		p.positions = make([]*TextV3PositionIter, k)
	}
	if sameTextV3PosTerm(p.terms[p.pairLo], p.terms[p.pairHi]) {
		posIt, err := p.reader.ReadPositions(p.terms[p.pairLo])
		if err != nil {
			return err
		}
		p.positions[p.pairLo] = posIt
		p.positions[p.pairHi] = posIt
	} else {
		pairIters, err := p.reader.ReadPositionsBatch([]TextV3TermInfo{p.terms[p.pairLo], p.terms[p.pairHi]})
		if err != nil {
			return err
		}
		p.positions[p.pairLo] = pairIters[0]
		p.positions[p.pairHi] = pairIters[1]
	}
	p.pairLoaded = true
	if k == 2 {
		p.allLoaded = true
	}
	return nil
}

func (p *textV3PhraseIter) loadRemainingPositions() error {
	k := len(p.terms)
	posLo := p.positions[p.pairLo]
	posHi := p.positions[p.pairHi]
	remSlotToUnique := make([]int, k)
	for i := range remSlotToUnique {
		remSlotToUnique[i] = -1
	}
	remTerms := make([]TextV3TermInfo, 0, k-2)
	for i := 0; i < k; i++ {
		if p.positions[i] != nil {
			continue
		}
		if sameTextV3PosTerm(p.terms[i], p.terms[p.pairLo]) {
			p.positions[i] = posLo
			continue
		}
		if sameTextV3PosTerm(p.terms[i], p.terms[p.pairHi]) {
			p.positions[i] = posHi
			continue
		}
		foundDup := -1
		for j, rt := range remTerms {
			if sameTextV3PosTerm(p.terms[i], rt) {
				foundDup = j
				break
			}
		}
		if foundDup >= 0 {
			remSlotToUnique[i] = foundDup
		} else {
			remSlotToUnique[i] = len(remTerms)
			remTerms = append(remTerms, p.terms[i])
		}
	}
	if len(remTerms) > 0 {
		remIters, err := p.reader.ReadPositionsBatch(remTerms)
		if err != nil {
			return err
		}
		for i := 0; i < k; i++ {
			if u := remSlotToUnique[i]; u >= 0 {
				p.positions[i] = remIters[u]
			}
		}
	}
	p.allLoaded = true
	return nil
}

func (p *textV3PhraseIter) findFrom(target uint32, ok bool) (uint32, bool) {
	k := len(p.postings)
	driver := p.postings[p.order[0]]

	for ok {
		matchedAll := true
		for oi := 1; oi < k; oi++ {
			it := p.postings[p.order[oi]]
			doc, childOK := it.Advance(target)
			if !childOK {
				p.err = it.Err()
				p.valid = false
				p.exhausted = true
				return 0, false
			}
			if doc > target {
				target = doc
				matchedAll = false
				break
			}
		}
		if !matchedAll {
			target, ok = driver.Advance(target)
			continue
		}

		// Stage 1: Lazy-load ONLY the 2 rarest terms on first aligned candidate.
		if !p.pairLoaded {
			if err := p.loadPairPositions(); err != nil {
				p.err = err
				p.valid = false
				p.exhausted = true
				return 0, false
			}
		}
		pLo, err := p.positions[p.pairLo].SeekDoc(p.postings[p.pairLo].DocIndex())
		if err != nil {
			p.err = err
			p.valid = false
			p.exhausted = true
			return 0, false
		}
		pHi, err := p.positions[p.pairHi].SeekDoc(p.postings[p.pairHi].DocIndex())
		if err != nil {
			p.err = err
			p.valid = false
			p.exhausted = true
			return 0, false
		}
		if !matchTextV3PosPair(pLo, pHi, p.pairDelta, p.maxSlop) {
			target, ok = driver.Next()
			continue
		}
		if k == 2 {
			p.curDoc = target
			p.valid = true
			return target, true
		}

		// Stage 2: Load remaining k-2 terms only once a candidate survives rarest-pair pruning.
		if !p.allLoaded {
			if err := p.loadRemainingPositions(); err != nil {
				p.err = err
				p.valid = false
				p.exhausted = true
				return 0, false
			}
		}
		p.posLists[p.pairLo] = pLo
		p.posLists[p.pairHi] = pHi
		for i := 0; i < k; i++ {
			if i == p.pairLo || i == p.pairHi {
				continue
			}
			pos, err := p.positions[i].SeekDoc(p.postings[i].DocIndex())
			if err != nil {
				p.err = err
				p.valid = false
				p.exhausted = true
				return 0, false
			}
			p.posLists[i] = pos
		}

		var matched bool
		if p.maxSlop == 0 {
			matched = matchTextV3ExactPhrase(p.posLists, p.exactIdx)
		} else {
			matched = matchTextV3SlopPhrase(p.posLists, p.maxSlop, p.exactIdx)
		}
		if matched {
			p.curDoc = target
			p.valid = true
			return target, true
		}

		target, ok = driver.Next()
	}

	p.err = driver.Err()
	p.valid = false
	p.exhausted = true
	return 0, false
}

func (p *textV3PhraseIter) Next() (uint32, bool) {
	if p.exhausted {
		return 0, false
	}
	target, ok := p.postings[p.order[0]].Next()
	return p.findFrom(target, ok)
}

func (p *textV3PhraseIter) Advance(target uint32) (uint32, bool) {
	if p.exhausted {
		return 0, false
	}
	if p.valid && p.curDoc >= target {
		return p.curDoc, true
	}
	cand, ok := p.postings[p.order[0]].Advance(target)
	return p.findFrom(cand, ok)
}

func (p *textV3PhraseIter) Err() error   { return p.err }
func (p *textV3PhraseIter) Cost() uint64 { return uint64(p.postings[p.order[0]].DocCount()) }
func (p *textV3PhraseIter) Reset() {
	for _, pit := range p.postings {
		pit.Reset()
	}
	for _, posIt := range p.positions {
		if posIt != nil {
			posIt.Reset()
		}
	}
	p.curDoc = 0
	p.valid = false
	p.exhausted = false
	p.err = nil
}

// --- Dense uint64 Bitset (up to 16M docs = 2 MiB) ---

var textV3BitsetPool = sync.Pool{
	New: func() any {
		return new([]uint64)
	},
}

func shouldUseDenseAndBitset(docCount uint32, numTerms int, rarestDF uint32) bool {
	if docCount == 0 || docCount > textV3BitsetMaxDocs || rarestDF == 0 {
		return false
	}
	if uint64(rarestDF) >= uint64(docCount)/8 {
		return true
	}
	return numTerms >= 3 && rarestDF >= 32768 && uint64(rarestDF) >= uint64(docCount)/256
}

type textV3Bitset struct {
	words  []uint64
	maxDoc uint32
	pooled bool
}

func newTextV3Bitset(maxDoc uint32) *textV3Bitset {
	numWords := int(maxDoc>>6) + 1
	return &textV3Bitset{
		words:  make([]uint64, numWords),
		maxDoc: maxDoc,
	}
}

func acquireTextV3Bitset(maxDoc uint32) *textV3Bitset {
	numWords := int(maxDoc>>6) + 1
	var words []uint64
	if ptr, ok := textV3BitsetPool.Get().(*[]uint64); ok && ptr != nil {
		if cap(*ptr) >= numWords {
			words = (*ptr)[:numWords]
			clear(words)
		} else {
			words = make([]uint64, numWords)
		}
	} else {
		words = make([]uint64, numWords)
	}
	return &textV3Bitset{
		words:  words,
		maxDoc: maxDoc,
		pooled: true,
	}
}

func (b *textV3Bitset) release() {
	if b == nil || !b.pooled || len(b.words) == 0 {
		return
	}
	words := b.words
	b.words = nil
	b.pooled = false
	textV3BitsetPool.Put(&words)
}

func (b *textV3Bitset) grow(maxDoc uint32) {
	if maxDoc <= b.maxDoc {
		return
	}
	need := int(maxDoc>>6) + 1
	if need > len(b.words) {
		grown := make([]uint64, need)
		copy(grown, b.words)
		b.words = grown
	}
	b.maxDoc = maxDoc
}

func (b *textV3Bitset) set(doc uint32) {
	b.words[doc>>6] |= uint64(1) << (doc & 63)
}

func (b *textV3Bitset) setRange(lo, hi uint32) {
	if lo >= hi || len(b.words) == 0 {
		return
	}
	maxExclusive := b.maxDoc + 1
	if hi > maxExclusive {
		hi = maxExclusive
	}
	if lo >= hi {
		return
	}
	startWord := int(lo >> 6)
	endWord := int((hi - 1) >> 6)
	loMask := ^uint64(0) << (lo & 63)
	hiBits := hi & 63
	var hiMask uint64
	if hiBits == 0 {
		hiMask = ^uint64(0)
	} else {
		hiMask = (uint64(1) << hiBits) - 1
	}
	if startWord == endWord {
		b.words[startWord] |= loMask & hiMask
		return
	}
	b.words[startWord] |= loMask
	for w := startWord + 1; w < endWord; w++ {
		b.words[w] = ^uint64(0)
	}
	b.words[endWord] |= hiMask
}

func (b *textV3Bitset) and(other *textV3Bitset) {
	n := len(b.words)
	if len(other.words) < n {
		n = len(other.words)
	}
	for i := 0; i < n; i++ {
		b.words[i] &= other.words[i]
	}
	for i := n; i < len(b.words); i++ {
		b.words[i] = 0
	}
}

func (b *textV3Bitset) andNot(other *textV3Bitset) {
	n := len(b.words)
	if len(other.words) < n {
		n = len(other.words)
	}
	for i := 0; i < n; i++ {
		b.words[i] &^= other.words[i]
	}
}

func (b *textV3Bitset) countOpts(opts TextV3ExecOptions) uint64 {
	if opts.MinDoc == 0 && !opts.hasUpperBound() {
		return b.count()
	}
	if len(b.words) == 0 {
		return 0
	}
	hi := b.maxDoc + 1
	if opts.hasUpperBound() && opts.MaxDoc < hi {
		hi = opts.MaxDoc
	}
	return b.countRange(opts.MinDoc, hi)
}

func (b *textV3Bitset) countAndNot(exc *textV3Bitset) uint64 {
	var total uint64
	n := len(b.words)
	if len(exc.words) < n {
		n = len(exc.words)
	}
	for i := 0; i < n; i++ {
		total += uint64(bits.OnesCount64(b.words[i] &^ exc.words[i]))
	}
	for i := n; i < len(b.words); i++ {
		total += uint64(bits.OnesCount64(b.words[i]))
	}
	return total
}

func (b *textV3Bitset) countAndNotRange(exc *textV3Bitset, lo, hi uint32) uint64 {
	if lo >= hi || len(b.words) == 0 {
		return 0
	}
	maxExclusive := b.maxDoc + 1
	if hi > maxExclusive {
		hi = maxExclusive
	}
	if lo >= hi {
		return 0
	}
	startWord := int(lo >> 6)
	endWord := int((hi - 1) >> 6)
	loMask := ^uint64(0) << (lo & 63)
	hiBits := hi & 63
	var hiMask uint64
	if hiBits == 0 {
		hiMask = ^uint64(0)
	} else {
		hiMask = (uint64(1) << hiBits) - 1
	}
	wordDiff := func(w int) uint64 {
		if w < len(exc.words) {
			return b.words[w] &^ exc.words[w]
		}
		return b.words[w]
	}
	if startWord == endWord {
		return uint64(bits.OnesCount64(wordDiff(startWord) & loMask & hiMask))
	}
	total := uint64(bits.OnesCount64(wordDiff(startWord) & loMask))
	for w := startWord + 1; w < endWord; w++ {
		total += uint64(bits.OnesCount64(wordDiff(w)))
	}
	total += uint64(bits.OnesCount64(wordDiff(endWord) & hiMask))
	return total
}

func (b *textV3Bitset) count() uint64 {
	var total uint64
	for _, w := range b.words {
		total += uint64(bits.OnesCount64(w))
	}
	return total
}

func (b *textV3Bitset) countRange(lo, hi uint32) uint64 {
	if lo >= hi || len(b.words) == 0 {
		return 0
	}
	maxExclusive := b.maxDoc + 1
	if hi > maxExclusive {
		hi = maxExclusive
	}
	if lo >= hi {
		return 0
	}
	startWord := int(lo >> 6)
	endWord := int((hi - 1) >> 6)
	loMask := ^uint64(0) << (lo & 63)
	hiBits := hi & 63
	var hiMask uint64
	if hiBits == 0 {
		hiMask = ^uint64(0)
	} else {
		hiMask = (uint64(1) << hiBits) - 1
	}
	if startWord == endWord {
		return uint64(bits.OnesCount64(b.words[startWord] & loMask & hiMask))
	}
	total := uint64(bits.OnesCount64(b.words[startWord] & loMask))
	for w := startWord + 1; w < endWord; w++ {
		total += uint64(bits.OnesCount64(b.words[w]))
	}
	total += uint64(bits.OnesCount64(b.words[endWord] & hiMask))
	return total
}

func (b *textV3Bitset) iter() *textV3BitsetIter {
	return &textV3BitsetIter{
		words: b.words,
		cost:  b.count(),
	}
}

type textV3BitsetIter struct {
	words     []uint64
	cost      uint64
	curDoc    uint32
	valid     bool
	exhausted bool
}

func (it *textV3BitsetIter) Advance(target uint32) (uint32, bool) {
	if it.exhausted {
		return 0, false
	}
	if it.valid && it.curDoc >= target {
		return it.curDoc, true
	}
	wIdx := int(target >> 6)
	if wIdx >= len(it.words) {
		it.valid = false
		it.exhausted = true
		return 0, false
	}
	w := it.words[wIdx] & (^uint64(0) << (target & 63))
	if w != 0 {
		it.curDoc = uint32(wIdx<<6) + uint32(bits.TrailingZeros64(w))
		it.valid = true
		return it.curDoc, true
	}
	for wIdx++; wIdx < len(it.words); wIdx++ {
		if w := it.words[wIdx]; w != 0 {
			it.curDoc = uint32(wIdx<<6) + uint32(bits.TrailingZeros64(w))
			it.valid = true
			return it.curDoc, true
		}
	}
	it.valid = false
	it.exhausted = true
	return 0, false
}

func (it *textV3BitsetIter) Next() (uint32, bool) {
	if it.exhausted {
		return 0, false
	}
	if !it.valid {
		return it.Advance(0)
	}
	if it.curDoc == ^uint32(0) {
		it.valid = false
		it.exhausted = true
		return 0, false
	}
	return it.Advance(it.curDoc + 1)
}

func (it *textV3BitsetIter) Err() error   { return nil }
func (it *textV3BitsetIter) Cost() uint64 { return it.cost }
func (it *textV3BitsetIter) Reset() {
	it.curDoc = 0
	it.valid = false
	it.exhausted = false
}
