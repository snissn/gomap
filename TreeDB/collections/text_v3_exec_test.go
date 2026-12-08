package collections

import (
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type textV3CountingReaderAt struct {
	ra             io.ReaderAt
	totalReads     atomic.Int64
	postingReads   atomic.Int64
	lexiconReads   atomic.Int64
	lexiconBytes   atomic.Int64
	postingsEndOff uint64
	lexiconStart   uint64
}

func (c *textV3CountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.totalReads.Add(1)
	uoff := uint64(off)
	if c.postingsEndOff > 0 && uoff < c.postingsEndOff {
		c.postingReads.Add(1)
	}
	if c.lexiconStart > 0 && uoff >= c.lexiconStart {
		c.lexiconReads.Add(1)
		c.lexiconBytes.Add(int64(len(p)))
	}
	return c.ra.ReadAt(p, off)
}

type textV3SynthDoc struct {
	docID     uint32
	serviceID uint32
	sevID     uint32
	scopeID   uint32
	timestamp int64
	body      string
	tokens    []string
	tokenPos  map[string][]uint32
}

type textV3SynthCorpus struct {
	docs          []textV3SynthDoc
	serviceSlices []TextV3SortedSlice
	reader        *TextV3Reader
	counter       *textV3CountingReaderAt
	baseTS        int64
}

func buildTextV3SynthCorpus(t testing.TB, numServices, docsPerService int) *textV3SynthCorpus {
	t.Helper()
	rng := rand.New(rand.NewSource(42))
	baseTS := int64(1_700_000_000_000_000_000)

	vocab := []string{
		"error", "timeout", "connection", "refused", "reset", "retry",
		"payment", "checkout", "database", "transaction", "validation",
		"authentication", "authorization", "latency", "warning", "critical",
		"http_500", "http_502", "https_503", "err01", "err02", "err99",
		"timeout_read", "timeout_write", "timeout_connect", "disconnect",
		"reconnect", "pool", "exhausted", "deadlock", "queue", "overflow",
	}

	totalDocs := numServices * docsPerService
	docs := make([]textV3SynthDoc, totalDocs)
	slicesOut := make([]TextV3SortedSlice, numServices)

	w := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:       TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})

	var docID uint32
	for svc := 0; svc < numServices; svc++ {
		minDoc := docID
		// Timestamps strictly descending within each service slice.
		svcMaxTS := baseTS + int64(docsPerService*10+svc*100)*1_000_000_000
		for j := 0; j < docsPerService; j++ {
			ts := svcMaxTS - int64(j*10)*1_000_000_000
			sev := uint32(rng.Intn(6))     // 0..5
			scope := uint32(rng.Intn(300)) // exercises both <256 fast array and >=256 map spill

			nTok := 4 + rng.Intn(8)
			toks := make([]string, 0, nTok+2)
			// Inject deterministic phrase patterns in a subset of docs.
			switch j % 17 {
			case 0:
				toks = append(toks, "connection", "reset", "retry")
			case 3:
				toks = append(toks, "connection", "pool", "reset")
			case 7:
				toks = append(toks, "error", "error", "timeout")
			case 11:
				toks = append(toks, "database", "transaction", "deadlock")
			}
			for len(toks) < nTok {
				toks = append(toks, vocab[rng.Intn(len(vocab))])
			}
			body := strings.Join(toks, " ")

			// Analyze using the exact same analyzer as TextV3Writer to build the oracle.
			var analyzed []string
			posMap := make(map[string][]uint32)
			if err := AnalyzeTextToSinkWithOptions(TextAnalyzerSplitByNonAlpha, nil, body, TextTokenSinkFunc(func(tok TextToken) error {
				if tok.Term == "" {
					return nil
				}
				analyzed = append(analyzed, tok.Term)
				posMap[tok.Term] = append(posMap[tok.Term], uint32(tok.Position))
				return nil
			})); err != nil {
				t.Fatalf("AnalyzeTextToSinkWithOptions: %v", err)
			}

			if err := w.AddDocument(docID, body); err != nil {
				t.Fatalf("AddDocument(%d): %v", docID, err)
			}
			docs[docID] = textV3SynthDoc{
				docID:     docID,
				serviceID: uint32(svc),
				sevID:     sev,
				scopeID:   scope,
				timestamp: ts,
				body:      body,
				tokens:    analyzed,
				tokenPos:  posMap,
			}
			docID++
		}
		slicesOut[svc] = TextV3SortedSlice{
			MinDoc:      minDoc,
			MaxDoc:      docID,
			MaxScore:    svcMaxTS,
			HasMaxScore: true,
		}
	}

	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	raw := buf.Bytes()
	counter := &textV3CountingReaderAt{ra: bytes.NewReader(raw)}
	reader, err := OpenTextV3Reader(counter, int64(len(raw)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	counter.postingsEndOff = reader.positionsOff + reader.positionsLen
	counter.lexiconStart = reader.lexiconOff

	return &textV3SynthCorpus{
		docs:          docs,
		serviceSlices: slicesOut,
		reader:        reader,
		counter:       counter,
		baseTS:        baseTS,
	}
}

func (c *textV3SynthCorpus) oracleEval(expr TextV3Expr, doc textV3SynthDoc) bool {
	switch e := expr.(type) {
	case textV3MatchAllExpr:
		return true
	case textV3TermExpr:
		_, ok := doc.tokenPos[e.term]
		return ok
	case textV3AndExpr:
		if len(e.children) == 0 {
			return false
		}
		for _, ch := range e.children {
			if !c.oracleEval(ch, doc) {
				return false
			}
		}
		return true
	case textV3OrExpr:
		for _, ch := range e.children {
			if c.oracleEval(ch, doc) {
				return true
			}
		}
		return false
	case textV3NotExpr:
		if e.include == nil {
			return false
		}
		if !c.oracleEval(e.include, doc) {
			return false
		}
		if e.exclude == nil {
			return true
		}
		return !c.oracleEval(e.exclude, doc)
	case textV3MinMatchExpr:
		if e.minMatch <= 0 {
			return true
		}
		cnt := 0
		for _, ch := range e.children {
			if c.oracleEval(ch, doc) {
				cnt++
			}
		}
		return cnt >= e.minMatch
	case textV3PhraseExpr:
		if len(e.terms) == 0 {
			return false
		}
		if len(e.terms) == 1 {
			_, ok := doc.tokenPos[e.terms[0]]
			return ok
		}
		posLists := make([][]uint32, len(e.terms))
		for i, term := range e.terms {
			p := doc.tokenPos[term]
			if len(p) == 0 {
				return false
			}
			posLists[i] = p
		}
		if e.slop == 0 {
			return matchTextV3ExactPhrase(posLists, make([]int, len(e.terms)))
		}
		return matchTextV3SlopPhrase(posLists, e.slop, make([]int, len(e.terms)))
	case textV3PrefixExpr:
		for term := range doc.tokenPos {
			if strings.HasPrefix(term, e.prefix) {
				return true
			}
		}
		return false
	case textV3RegexpExpr:
		re := regexp.MustCompile("^(?:" + e.pattern + ")$")
		for term := range doc.tokenPos {
			if re.MatchString(term) {
				return true
			}
		}
		return false
	case textV3SuffixExpr:
		for term := range doc.tokenPos {
			if strings.HasSuffix(term, e.suffix) {
				return true
			}
		}
		return false
	case textV3InfixExpr:
		for term := range doc.tokenPos {
			if strings.Contains(term, e.substr) {
				return true
			}
		}
		return false
	default:
		panic(fmt.Sprintf("unknown expr %T", expr))
	}
}

func (c *textV3SynthCorpus) oracleMatches(expr TextV3Expr, opts TextV3ExecOptions) []uint32 {
	if opts.isEmptyRange() {
		return nil
	}
	var out []uint32
	for _, doc := range c.docs {
		if doc.docID < opts.MinDoc {
			continue
		}
		if opts.hasUpperBound() && doc.docID >= opts.MaxDoc {
			break
		}
		if !c.oracleEval(expr, doc) {
			continue
		}
		if opts.Filter != nil && !opts.Filter(doc.docID) {
			continue
		}
		out = append(out, doc.docID)
	}
	return out
}

func TestTextV3Exec_ZeroPostingReadsO1Count(t *testing.T) {
	corpus := buildTextV3SynthCorpus(t, 4, 300) // 1200 docs (multi-block postings)

	tests := []struct {
		name string
		expr TextV3Expr
		opts TextV3ExecOptions
	}{
		{name: "single_term_hit", expr: TextV3Term("error")},
		{name: "single_term_miss", expr: TextV3Term("nonexistent_xyz")},
		{name: "match_all", expr: TextV3MatchAll()},
		{name: "match_all_range", expr: TextV3MatchAll(), opts: TextV3ExecOptions{MinDoc: 100, MaxDoc: 450}},
		{name: "single_term_phrase", expr: TextV3Phrase([]string{"timeout"}, 0)},
		{name: "single_term_prefix", expr: TextV3Prefix("deadlo")},
		{name: "single_term_regexp_exact", expr: TextV3Regexp("deadlock")},
		{name: "and_short_circuit_missing", expr: TextV3And(TextV3Term("missing_term"), TextV3Suffix("tion"))},
		{name: "empty_range", expr: TextV3Term("error"), opts: TextV3ExecOptions{MinDoc: 200, MaxDoc: 100}},
		{name: "zero_max_doc_bounded", expr: TextV3Term("error"), opts: TextV3ExecOptions{MinDoc: 0, MaxDoc: 0, HasMaxDoc: true}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			beforePostings := corpus.counter.postingReads.Load()
			got, err := corpus.reader.CountWithOptions(tc.expr, tc.opts)
			if err != nil {
				t.Fatalf("CountWithOptions: %v", err)
			}
			afterPostings := corpus.counter.postingReads.Load()
			if afterPostings != beforePostings {
				t.Fatalf("expected 0 posting reads, got %d", afterPostings-beforePostings)
			}
			want := uint64(len(corpus.oracleMatches(tc.expr, tc.opts)))
			if got != want {
				t.Fatalf("count mismatch: got %d want %d", got, want)
			}
		})
	}
}

func TestTextV3Exec_AllQueryShapesAgainstOracle(t *testing.T) {
	corpus := buildTextV3SynthCorpus(t, 6, 350) // 2100 docs -> 16+ 128-doc blocks per common term

	cases := []struct {
		name string
		expr TextV3Expr
	}{
		{"term_hit", TextV3Term("error")},
		{"term_miss", TextV3Term("no_such_token")},
		{"match_all", TextV3MatchAll()},
		{"and_2", TextV3And(TextV3Term("error"), TextV3Term("timeout"))},
		{"and_3", TextV3And(TextV3Term("error"), TextV3Term("connection"), TextV3Term("reset"))},
		{"and_with_miss", TextV3And(TextV3Term("error"), TextV3Term("no_such_token"))},
		{"and_nested_match_all", TextV3And(TextV3MatchAll(), TextV3Term("deadlock"), TextV3Term("database"))},
		{"or_2", TextV3Or(TextV3Term("deadlock"), TextV3Term("overflow"))},
		{"or_3", TextV3Or(TextV3Term("deadlock"), TextV3Term("overflow"), TextV3Term("exhausted"))},
		{"or_6_bitset", TextV3Or(
			TextV3Term("deadlock"), TextV3Term("overflow"), TextV3Term("exhausted"),
			TextV3Term("payment"), TextV3Term("checkout"), TextV3Term("latency"),
		)},
		{"or_with_miss", TextV3Or(TextV3Term("no_such_token"), TextV3Term("deadlock"))},
		{"not_basic", TextV3Not(TextV3Term("error"), TextV3Term("timeout"))},
		{"not_match_all", TextV3Not(TextV3MatchAll(), TextV3Term("error"))},
		{"not_missing_exclude", TextV3Not(TextV3Term("deadlock"), TextV3Term("no_such_token"))},
		{"not_missing_include", TextV3Not(TextV3Term("no_such_token"), TextV3Term("error"))},
		{"not_exclude_all", TextV3Not(TextV3Term("error"), TextV3MatchAll())},
		{"min_match_2_of_4", TextV3MinMatch(2,
			TextV3Term("error"), TextV3Term("timeout"), TextV3Term("connection"), TextV3Term("deadlock"),
		)},
		{"min_match_3_of_4", TextV3MinMatch(3,
			TextV3Term("error"), TextV3Term("timeout"), TextV3Term("connection"), TextV3Term("reset"),
		)},
		{"min_match_1_of_3", TextV3MinMatch(1, TextV3Term("deadlock"), TextV3Term("overflow"), TextV3Term("queue"))},
		{"min_match_4_of_4", TextV3MinMatch(4, TextV3Term("error"), TextV3Term("timeout"), TextV3Term("connection"), TextV3Term("reset"))},
		{"min_match_5_of_4", TextV3MinMatch(5, TextV3Term("error"), TextV3Term("timeout"), TextV3Term("connection"), TextV3Term("reset"))},
		{"min_match_0_of_2", TextV3MinMatch(0, TextV3Term("error"), TextV3Term("timeout"))},
		{"phrase_exact_2", TextV3Phrase([]string{"connection", "reset"}, 0)},
		{"phrase_exact_3", TextV3Phrase([]string{"connection", "reset", "retry"}, 0)},
		{"phrase_slop_1", TextV3Phrase([]string{"connection", "reset"}, 1)},
		{"phrase_slop_2", TextV3Phrase([]string{"connection", "reset"}, 2)},
		{"phrase_repeated_term", TextV3Phrase([]string{"error", "error"}, 0)},
		{"phrase_single_term", TextV3Phrase([]string{"deadlock"}, 0)},
		{"phrase_missing_term", TextV3Phrase([]string{"connection", "no_such_token"}, 0)},
		{"phrase_or_term", TextV3Or(TextV3Phrase([]string{"connection", "reset"}, 0), TextV3Term("deadlock"))},
		{"phrase_and_term", TextV3And(TextV3Phrase([]string{"connection", "reset"}, 1), TextV3Term("error"))},
		{"phrase_and_not_term", TextV3Not(TextV3Phrase([]string{"connection", "reset"}, 1), TextV3Term("pool"))},
		{"term_and_not_phrase", TextV3Not(TextV3Term("connection"), TextV3Phrase([]string{"connection", "reset"}, 0))},
		{"min_match_with_phrase_and_prefix", TextV3MinMatch(2,
			TextV3Phrase([]string{"connection", "reset"}, 0),
			TextV3Prefix("timeout"),
			TextV3Term("deadlock"),
		)},
		{"prefix_timeout", TextV3Prefix("timeout")},
		{"prefix_err", TextV3Prefix("err")},
		{"prefix_none", TextV3Prefix("zzz_")},
		{"regexp_anchored_prefix", TextV3Regexp("^err[0-9]+$")},
		{"regexp_unanchored_prefix", TextV3Regexp("timeout_.*")},
		{"regexp_exact", TextV3Regexp("deadlock")},
		{"regexp_alt_common_prefix", TextV3Regexp("(?:http|https)_[0-9]+")},
		{"regexp_no_prefix", TextV3Regexp(".*tion")},
		{"regexp_case_fold", TextV3Regexp("(?i)error")},
		{"suffix_tion", TextV3Suffix("tion")},
		{"suffix_none", TextV3Suffix("qqq")},
		{"infix_nnec", TextV3Infix("nnec")},
		{"infix_none", TextV3Infix("qqq")},
		{"complex_nested", TextV3And(
			TextV3Or(TextV3Prefix("http"), TextV3Suffix("tion")),
			TextV3Not(TextV3Infix("err"), TextV3Term("err99")),
		)},
	}

	filterHighSev := func(docID uint32) bool {
		return corpus.docs[docID].sevID >= 3
	}

	optConfigs := []struct {
		name string
		opts TextV3ExecOptions
	}{
		{"full", TextV3ExecOptions{}},
		{"range_mid", TextV3ExecOptions{MinDoc: 350, MaxDoc: 1050}},
		{"filter_sev", TextV3ExecOptions{Filter: filterHighSev}},
		{"range_and_filter", TextV3ExecOptions{MinDoc: 700, MaxDoc: 1750, Filter: filterHighSev}},
	}

	for _, tc := range cases {
		for _, oc := range optConfigs {
			t.Run(tc.name+"/"+oc.name, func(t *testing.T) {
				want := corpus.oracleMatches(tc.expr, oc.opts)

				gotCount, err := corpus.reader.CountWithOptions(tc.expr, oc.opts)
				if err != nil {
					t.Fatalf("CountWithOptions: %v", err)
				}
				if gotCount != uint64(len(want)) {
					t.Fatalf("Count mismatch: got %d want %d", gotCount, len(want))
				}

				var gotDocs []uint32
				if err := corpus.reader.ForEach(tc.expr, oc.opts, func(docID uint32) bool {
					gotDocs = append(gotDocs, docID)
					return true
				}); err != nil {
					t.Fatalf("ForEach: %v", err)
				}
				if len(gotDocs) != len(want) {
					t.Fatalf("ForEach len mismatch: got %d want %d", len(gotDocs), len(want))
				}
				for i := range want {
					if gotDocs[i] != want[i] {
						t.Fatalf("ForEach[%d] mismatch: got %d want %d", i, gotDocs[i], want[i])
					}
				}
			})
		}
	}
}

func TestTextV3Exec_RegexpPrefixSeekAvoidsFullLexiconScan(t *testing.T) {
	// Build a large lexicon (>64 KiB even after front-coding) so lexicon blocks
	// are NOT cached in tailBuf and we can verify ScanLexiconPrefix reads far
	// fewer lexicon blocks than ScanLexiconAll.
	w := NewTextV3Writer(TextV3WriterOptions{Analyzer: TextAnalyzerSplitByNonAlpha})
	for i := 0; i < 6000; i++ {
		term := fmt.Sprintf("tok%05dpayload%08xabcdef0123456789", i, i*2654435761)
		if err := w.AddDocument(uint32(i), term); err != nil {
			t.Fatalf("AddDocument: %v", err)
		}
	}
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	raw := buf.Bytes()
	counter := &textV3CountingReaderAt{ra: bytes.NewReader(raw)}
	reader, err := OpenTextV3Reader(counter, int64(len(raw)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	if reader.cachedLexicon != nil {
		t.Fatalf("expected lexicon larger than 64KiB tail window")
	}
	counter.lexiconStart = reader.lexiconOff

	// Anchored prefix regexp should seek directly to tok042* blocks.
	beforeBytes := counter.lexiconBytes.Load()
	cnt, err := reader.Count(TextV3Regexp("tok042[0-9]{2}payload.*"))
	if err != nil {
		t.Fatalf("Count prefix regexp: %v", err)
	}
	prefixLexBytes := counter.lexiconBytes.Load() - beforeBytes
	if cnt != 100 {
		t.Fatalf("prefix regexp count: got %d want 100", cnt)
	}

	// Unanchored no-prefix regexp must scan all lexicon blocks.
	beforeBytes = counter.lexiconBytes.Load()
	cntAll, err := reader.Count(TextV3Regexp(".*042[0-9]{2}payload.*"))
	if err != nil {
		t.Fatalf("Count full regexp: %v", err)
	}
	fullLexBytes := counter.lexiconBytes.Load() - beforeBytes
	if cntAll != 100 {
		t.Fatalf("full regexp count: got %d want 100", cntAll)
	}
	if prefixLexBytes >= fullLexBytes/4 {
		t.Fatalf("expected prefix regexp to read far fewer lexicon bytes: prefix=%d full=%d", prefixLexBytes, fullLexBytes)
	}
}

func TestTextV3CoalescedPostingsBatchReadAtCount(t *testing.T) {
	// Index 100 consecutive "connNNN" terms plus surrounding filler terms so
	// prefix expansion matches 100 contiguous terms in the postings section.
	w := NewTextV3Writer(TextV3WriterOptions{Analyzer: TextAnalyzerSplitByNonAlpha})
	const numConnTerms = 100
	const docsPerTerm = 20
	var docID uint32
	for i := 0; i < numConnTerms; i++ {
		term := fmt.Sprintf("conn%03d", i)
		for j := 0; j < docsPerTerm; j++ {
			if err := w.AddDocument(docID, fmt.Sprintf("aaa%03d %s zzz%03d", i, term, i)); err != nil {
				t.Fatalf("AddDocument(%d): %v", docID, err)
			}
			docID++
		}
	}

	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	raw := buf.Bytes()
	counter := &textV3CountingReaderAt{ra: bytes.NewReader(raw)}
	reader, err := OpenTextV3Reader(counter, int64(len(raw)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	counter.postingsEndOff = reader.postingsOff + reader.postingsLen

	// 1. Prefix query Count (bitset path): 100 terms coalesced into <= 2 posting ReadAt calls.
	before := counter.postingReads.Load()
	cnt, err := reader.Count(TextV3Prefix("conn"))
	if err != nil {
		t.Fatalf("Count(Prefix): %v", err)
	}
	postingReads := counter.postingReads.Load() - before
	if cnt != numConnTerms*docsPerTerm {
		t.Fatalf("Count(Prefix)=%d want %d", cnt, numConnTerms*docsPerTerm)
	}
	if postingReads > 2 {
		t.Fatalf("expected <= 2 coalesced posting ReadAt calls for 100-term prefix Count, got %d", postingReads)
	}

	// 2. Prefix query CollectLimit (streaming early-exit path): also <= 2 posting ReadAt calls.
	before = counter.postingReads.Load()
	lim, err := reader.CollectLimit(TextV3Prefix("conn"), TextV3ExecOptions{}, 50)
	if err != nil {
		t.Fatalf("CollectLimit(Prefix): %v", err)
	}
	postingReadsLim := counter.postingReads.Load() - before
	if len(lim) != 50 {
		t.Fatalf("CollectLimit len=%d want 50", len(lim))
	}
	if postingReadsLim > 2 {
		t.Fatalf("expected <= 2 coalesced posting ReadAt calls for 100-term prefix CollectLimit, got %d", postingReadsLim)
	}

	// 3. Direct ReadPostingsBatch preserves original unsorted order and handles duplicates.
	var infos []TextV3TermInfo
	if err := reader.ScanLexiconPrefix("conn", func(info TextV3TermInfo) (bool, error) {
		infos = append(infos, info)
		return true, nil
	}); err != nil {
		t.Fatalf("ScanLexiconPrefix: %v", err)
	}
	if len(infos) != numConnTerms {
		t.Fatalf("expanded %d terms, want %d", len(infos), numConnTerms)
	}
	// Reverse order and duplicate the first element to test order preservation + overlap.
	reversed := make([]TextV3TermInfo, len(infos)+1)
	for i := range infos {
		reversed[i] = infos[len(infos)-1-i]
	}
	reversed[len(infos)] = infos[0]

	before = counter.postingReads.Load()
	iters, err := reader.ReadPostingsBatch(reversed)
	if err != nil {
		t.Fatalf("ReadPostingsBatch: %v", err)
	}
	batchReads := counter.postingReads.Load() - before
	if batchReads > 2 {
		t.Fatalf("ReadPostingsBatch issued %d ReadAt calls, want <= 2", batchReads)
	}
	if len(iters) != len(reversed) {
		t.Fatalf("ReadPostingsBatch len=%d want %d", len(iters), len(reversed))
	}
	// Verify reversed[0] is conn099 (docs [1980..1999]) and reversed[last] is conn000 (docs [0..19]).
	firstDoc, ok := iters[0].Next()
	if !ok || firstDoc != (numConnTerms-1)*docsPerTerm {
		t.Fatalf("iters[0].Next()=%d,%v want %d,true", firstDoc, ok, (numConnTerms-1)*docsPerTerm)
	}
	lastDoc, ok := iters[len(iters)-1].Next()
	if !ok || lastDoc != 0 {
		t.Fatalf("iters[last].Next()=%d,%v want 0,true", lastDoc, ok)
	}
}

func TestTextV3Exec_GroupByCount(t *testing.T) {
	corpus := buildTextV3SynthCorpus(t, 5, 300)
	expr := TextV3And(TextV3Or(TextV3Term("error"), TextV3Prefix("timeout")), TextV3Not(TextV3MatchAll(), TextV3Term("deadlock")))
	opts := TextV3ExecOptions{
		MinDoc: 150,
		MaxDoc: 1350,
		Filter: func(docID uint32) bool { return corpus.docs[docID].sevID >= 1 },
	}
	wantDocs := corpus.oracleMatches(expr, opts)

	t.Run("single_key_severity_dense_and_map", func(t *testing.T) {
		want := make(map[uint32]uint64)
		for _, d := range wantDocs {
			want[corpus.docs[d].sevID]++
		}
		keyFn := func(docID uint32) (uint32, bool) {
			return corpus.docs[docID].sevID, true
		}
		gotMap, err := corpus.reader.GroupByCount(expr, opts, keyFn)
		if err != nil {
			t.Fatalf("GroupByCount: %v", err)
		}
		if len(gotMap) != len(want) {
			t.Fatalf("GroupByCount len %d != %d", len(gotMap), len(want))
		}
		for k, v := range want {
			if gotMap[k] != v {
				t.Fatalf("key %d: got %d want %d", k, gotMap[k], v)
			}
		}

		gotDense, err := corpus.reader.GroupByCountDense(expr, opts, 6, keyFn)
		if err != nil {
			t.Fatalf("GroupByCountDense: %v", err)
		}
		for k, v := range want {
			if gotDense[k] != v {
				t.Fatalf("dense key %d: got %d want %d", k, gotDense[k], v)
			}
		}
	})

	t.Run("packed_two_key_and_null_skip", func(t *testing.T) {
		want := make(map[uint32]uint64)
		keyFn := func(docID uint32) (uint32, bool) {
			doc := corpus.docs[docID]
			if doc.scopeID%13 == 0 {
				return 0, false // NULL group key
			}
			// Pack (sevID, scopeID): exceeds 256 so map spill path is exercised.
			return (doc.sevID << 9) | doc.scopeID, true
		}
		for _, d := range wantDocs {
			if k, ok := keyFn(d); ok {
				want[k]++
			}
		}
		got, err := corpus.reader.GroupByCount(expr, opts, keyFn)
		if err != nil {
			t.Fatalf("GroupByCount 2-key: %v", err)
		}
		if len(got) != len(want) {
			t.Fatalf("2-key len %d != %d", len(got), len(want))
		}
		for k, v := range want {
			if got[k] != v {
				t.Fatalf("2-key %d: got %d want %d", k, got[k], v)
			}
		}
	})

	t.Run("minute_bucket", func(t *testing.T) {
		want := make(map[uint32]uint64)
		keyFn := func(docID uint32) (uint32, bool) {
			delta := corpus.docs[docID].timestamp - corpus.baseTS
			if delta < 0 {
				return 0, false
			}
			return uint32(delta / 60_000_000_000), true
		}
		for _, d := range wantDocs {
			if k, ok := keyFn(d); ok {
				want[k]++
			}
		}
		got, err := corpus.reader.GroupByCount(expr, opts, keyFn)
		if err != nil {
			t.Fatalf("GroupByCount minute: %v", err)
		}
		if len(got) != len(want) {
			t.Fatalf("minute len %d != %d", len(got), len(want))
		}
		for k, v := range want {
			if got[k] != v {
				t.Fatalf("minute %d: got %d want %d", k, got[k], v)
			}
		}
	})
}

func TestTextV3Exec_CollectLimitEarlyExit(t *testing.T) {
	corpus := buildTextV3SynthCorpus(t, 4, 400) // 1600 docs

	exprs := []TextV3Expr{
		TextV3Term("error"),
		TextV3And(TextV3Term("error"), TextV3Term("timeout")),
		TextV3Or(TextV3Term("error"), TextV3Term("timeout"), TextV3Term("connection"), TextV3Term("reset"), TextV3Term("retry")),
		TextV3Phrase([]string{"connection", "reset"}, 1),
		TextV3Not(TextV3MatchAll(), TextV3Term("error")),
		TextV3MinMatch(2, TextV3Term("error"), TextV3Term("timeout"), TextV3Term("connection")),
	}

	const limit = 15
	for i, expr := range exprs {
		t.Run(fmt.Sprintf("expr_%d", i), func(t *testing.T) {
			var filterCalls int
			opts := TextV3ExecOptions{
				MinDoc: 100,
				MaxDoc: 1500,
				Filter: func(docID uint32) bool {
					filterCalls++
					return corpus.docs[docID].sevID >= 2
				},
			}
			got, err := corpus.reader.CollectLimit(expr, opts, limit)
			if err != nil {
				t.Fatalf("CollectLimit: %v", err)
			}
			wantAll := corpus.oracleMatches(expr, TextV3ExecOptions{
				MinDoc: 100,
				MaxDoc: 1500,
				Filter: func(docID uint32) bool { return corpus.docs[docID].sevID >= 2 },
			})
			want := wantAll
			if len(want) > limit {
				want = want[:limit]
			}
			if len(got) != len(want) {
				t.Fatalf("len mismatch: got %d want %d", len(got), len(want))
			}
			for j := range want {
				if got[j] != want[j] {
					t.Fatalf("doc[%d]: got %d want %d", j, got[j], want[j])
				}
			}
			// Verify early exit stopped before scanning all matching docs when there were many more.
			if len(wantAll) > limit*3 {
				lastGot := got[len(got)-1]
				if filterCalls >= int(lastGot-opts.MinDoc+2) && filterCalls >= len(wantAll) {
					t.Fatalf("expected early exit: filterCalls=%d totalMatches=%d", filterCalls, len(wantAll))
				}
			}
		})
	}
}

func TestTextV3Exec_CollectTopKAndSortedSlices(t *testing.T) {
	corpus := buildTextV3SynthCorpus(t, 6, 300) // 6 services, each sorted Timestamp DESC
	expr := TextV3Or(TextV3Term("error"), TextV3Phrase([]string{"connection", "reset"}, 0))
	filter := func(docID uint32) bool { return corpus.docs[docID].sevID >= 2 }
	const k = 25

	// Oracle: collect all matching docs, sort by (timestamp DESC, docID ASC), take top k.
	allMatches := corpus.oracleMatches(expr, TextV3ExecOptions{Filter: filter})
	want := make([]TextV3ScoredDoc, len(allMatches))
	for i, d := range allMatches {
		want[i] = TextV3ScoredDoc{DocID: d, Score: corpus.docs[d].timestamp}
	}
	sort.Slice(want, func(i, j int) bool {
		if want[i].Score != want[j].Score {
			return want[i].Score > want[j].Score
		}
		return want[i].DocID < want[j].DocID
	})
	if len(want) > k {
		want = want[:k]
	}

	// 1. CollectTopK
	gotTopK, err := corpus.reader.CollectTopK(expr, TextV3ExecOptions{Filter: filter}, k, func(docID uint32) int64 {
		return corpus.docs[docID].timestamp
	})
	if err != nil {
		t.Fatalf("CollectTopK: %v", err)
	}
	if len(gotTopK) != len(want) {
		t.Fatalf("CollectTopK len %d != %d", len(gotTopK), len(want))
	}
	for i := range want {
		if gotTopK[i] != want[i] {
			t.Fatalf("CollectTopK[%d] got %+v want %+v", i, gotTopK[i], want[i])
		}
	}

	// 2. CollectTopKSortedSlices with HasMaxScore=true (and verify early stop!)
	var scoredCount int
	gotSlices, err := corpus.reader.CollectTopKSortedSlices(expr, corpus.serviceSlices, filter, k, func(docID uint32) int64 {
		scoredCount++
		return corpus.docs[docID].timestamp
	})
	if err != nil {
		t.Fatalf("CollectTopKSortedSlices: %v", err)
	}
	if len(gotSlices) != len(want) {
		t.Fatalf("CollectTopKSortedSlices len %d != %d", len(gotSlices), len(want))
	}
	for i := range want {
		if gotSlices[i] != want[i] {
			t.Fatalf("CollectTopKSortedSlices[%d] got %+v want %+v", i, gotSlices[i], want[i])
		}
	}
	if scoredCount >= len(allMatches) {
		t.Fatalf("expected CollectTopKSortedSlices early stop: scored=%d totalMatches=%d", scoredCount, len(allMatches))
	}

	// 3. CollectTopKSortedSlices without HasMaxScore (ascending MinDoc order)
	noMaxSlices := make([]TextV3SortedSlice, len(corpus.serviceSlices))
	for i, s := range corpus.serviceSlices {
		noMaxSlices[i] = TextV3SortedSlice{MinDoc: s.MinDoc, MaxDoc: s.MaxDoc}
	}
	gotNoMax, err := corpus.reader.CollectTopKSortedSlices(expr, noMaxSlices, filter, k, func(docID uint32) int64 {
		return corpus.docs[docID].timestamp
	})
	if err != nil {
		t.Fatalf("CollectTopKSortedSlices(noMax): %v", err)
	}
	if len(gotNoMax) != len(want) {
		t.Fatalf("CollectTopKSortedSlices(noMax) len %d != %d", len(gotNoMax), len(want))
	}
	for i := range want {
		if gotNoMax[i] != want[i] {
			t.Fatalf("CollectTopKSortedSlices(noMax)[%d] got %+v want %+v", i, gotNoMax[i], want[i])
		}
	}
}

func TestTextV3Exec_Errors(t *testing.T) {
	// Index without positions.
	w := NewTextV3Writer(TextV3WriterOptions{Analyzer: TextAnalyzerSplitByNonAlpha, StorePositions: false})
	_ = w.AddDocument(0, "connection reset")
	var buf bytes.Buffer
	_, _ = w.WriteTo(&buf)
	r, err := OpenTextV3Reader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}

	if _, err := r.Count(TextV3Phrase([]string{"connection", "reset"}, 0)); err == nil {
		t.Fatalf("expected error for multi-term phrase without positions")
	}
	if _, err := r.Count(TextV3Phrase([]string{"connection", "reset"}, -1)); err == nil {
		t.Fatalf("expected error for negative slop")
	}
	if _, err := r.Count(TextV3Regexp("[unclosed")); err == nil {
		t.Fatalf("expected error for invalid regexp")
	}
}

func TestTextV3Exec_ConcurrentReads(t *testing.T) {
	corpus := buildTextV3SynthCorpus(t, 4, 250)

	const workers = 8
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 20; iter++ {
				if _, err := corpus.reader.Count(TextV3Term("error")); err != nil {
					errCh <- err
					return
				}
				if _, err := corpus.reader.Count(TextV3And(TextV3Term("error"), TextV3Prefix("timeout"))); err != nil {
					errCh <- err
					return
				}
				if _, err := corpus.reader.GroupByCount(
					TextV3Or(TextV3Phrase([]string{"connection", "reset"}, 1), TextV3Suffix("tion")),
					TextV3ExecOptions{MinDoc: 50, MaxDoc: 900},
					func(docID uint32) (uint32, bool) { return corpus.docs[docID].sevID, true },
				); err != nil {
					errCh <- err
					return
				}
				if _, err := corpus.reader.CollectLimit(
					TextV3MinMatch(2, TextV3Term("error"), TextV3Term("timeout"), TextV3Term("connection")),
					TextV3ExecOptions{},
					10,
				); err != nil {
					errCh <- err
					return
				}
				if _, err := corpus.reader.CollectTopKSortedSlices(
					TextV3Term("error"),
					corpus.serviceSlices,
					nil,
					10,
					func(docID uint32) int64 { return corpus.docs[docID].timestamp },
				); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent exec error: %v", err)
	}
}

func BenchmarkTextV3ExecAndCount(b *testing.B) {
	corpus := buildTextV3SynthCorpus(b, 8, 5000) // 40,000 docs
	expr := TextV3And(TextV3Term("error"), TextV3Term("timeout"))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cnt, err := corpus.reader.Count(expr)
		if err != nil {
			b.Fatal(err)
		}
		if cnt == 0 {
			b.Fatal("expected non-zero count")
		}
	}
}

func BenchmarkTextV3ExecGroupBy(b *testing.B) {
	corpus := buildTextV3SynthCorpus(b, 8, 5000) // 40,000 docs
	expr := TextV3Or(TextV3Term("error"), TextV3Term("timeout"))
	keyFn := func(docID uint32) (uint32, bool) {
		return corpus.docs[docID].sevID, true
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		counts, err := corpus.reader.GroupByCountDense(expr, TextV3ExecOptions{}, 6, keyFn)
		if err != nil {
			b.Fatal(err)
		}
		if len(counts) != 6 {
			b.Fatal("unexpected bucket count")
		}
	}
}

func TestTextV3Exec_ZSTDParityAndParallelPhrase(t *testing.T) {
	corpus := buildTextV3SynthCorpus(t, 4, 300) // 1,200 docs

	// Rebuild identical documents with ZSTD lexicon + ZSTD positions enabled.
	wZ := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:          TextAnalyzerSplitByNonAlpha,
		StorePositions:    true,
		CompressLexicon:   true,
		CompressPositions: true,
	})
	for _, d := range corpus.docs {
		if err := wZ.AddDocument(d.docID, d.body); err != nil {
			t.Fatalf("AddDocument(%d): %v", d.docID, err)
		}
	}
	zData := buildTextV3Bytes(t, wZ)
	rZ, err := OpenTextV3Reader(bytes.NewReader(zData), int64(len(zData)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(zstd): %v", err)
	}

	exprs := []struct {
		name string
		expr TextV3Expr
	}{
		{"term", TextV3Term("error")},
		{"and_3", TextV3And(TextV3Term("error"), TextV3Term("timeout"), TextV3Term("connection"))},
		{"or_4", TextV3Or(TextV3Term("payment"), TextV3Term("checkout"), TextV3Term("deadlock"), TextV3Term("overflow"))},
		{"not", TextV3Not(TextV3Term("error"), TextV3Term("warning"))},
		{"min_match", TextV3MinMatch(2, TextV3Term("error"), TextV3Term("timeout"), TextV3Term("connection"), TextV3Term("retry"))},
		{"phrase_exact", TextV3Phrase([]string{"connection", "reset", "retry"}, 0)},
		{"phrase_slop", TextV3Phrase([]string{"connection", "reset"}, 2)},
		{"phrase_repeat", TextV3Phrase([]string{"error", "error", "timeout"}, 0)},
		{"prefix", TextV3Prefix("timeout")},
		{"regexp", TextV3Regexp("http[s]?_50[023]")},
		{"suffix", TextV3Suffix("tion")},
		{"infix", TextV3Infix("connect")},
		{"and_phrase_not", TextV3And(TextV3Phrase([]string{"database", "transaction", "deadlock"}, 0), TextV3Not(TextV3MatchAll(), TextV3Term("warning")))},
	}

	for _, tc := range exprs {
		t.Run(tc.name, func(t *testing.T) {
			wantCnt, err := corpus.reader.Count(tc.expr)
			if err != nil {
				t.Fatalf("raw Count: %v", err)
			}
			gotCnt, err := rZ.Count(tc.expr)
			if err != nil {
				t.Fatalf("zstd Count: %v", err)
			}
			if gotCnt != wantCnt {
				t.Fatalf("Count mismatch: zstd=%d raw=%d", gotCnt, wantCnt)
			}

			var wantDocs, gotDocs []uint32
			if err := corpus.reader.ForEach(tc.expr, TextV3ExecOptions{MinDoc: 100, MaxDoc: 1100}, func(docID uint32) bool {
				wantDocs = append(wantDocs, docID)
				return true
			}); err != nil {
				t.Fatalf("raw ForEach: %v", err)
			}
			if err := rZ.ForEach(tc.expr, TextV3ExecOptions{MinDoc: 100, MaxDoc: 1100}, func(docID uint32) bool {
				gotDocs = append(gotDocs, docID)
				return true
			}); err != nil {
				t.Fatalf("zstd ForEach: %v", err)
			}
			if !slices.Equal(gotDocs, wantDocs) {
				t.Fatalf("ForEach mismatch: len(zstd)=%d len(raw)=%d", len(gotDocs), len(wantDocs))
			}
		})
	}

	// Verify 4-term Phrase and multi-term AND/OR/NOT/MinMatch execute parallel
	// ReadAt calls across widely-separated terms (disjoint lexicon, postings,
	// and positions ranges).
	wPar := NewTextV3Writer(TextV3WriterOptions{
		Analyzer:          TextAnalyzerSplitByNonAlpha,
		StorePositions:    true,
		CompressLexicon:   true,
		CompressPositions: true,
		LexiconBlockTerms: 16,
	})
	phraseTerms := []string{"aa_tok", "gg_tok", "mm_tok", "tt_tok"}
	const numDocs = 2000
	for docID := uint32(0); docID < numDocs; docID++ {
		toks := make([]TextToken, 0, 24)
		pos := 0
		if docID%4 == 0 {
			for _, pt := range phraseTerms {
				toks = append(toks, TextToken{Term: pt, Position: pos})
				pos++
			}
		} else if docID%4 == 1 {
			// Reverse order: matches AND, not Phrase.
			for i := len(phraseTerms) - 1; i >= 0; i-- {
				toks = append(toks, TextToken{Term: phraseTerms[i], Position: pos})
				pos++
			}
		}
		for b, prefix := range []string{"bb", "hh", "nn"} {
			for k := 0; k < 4; k++ {
				h := uint64(docID*4+uint32(k))*0x9e3779b97f4a7c15 ^ uint64(b+1)*0xbf58476d1ce4e5b9
				term := fmt.Sprintf("%s_%016x_%06d", prefix, h, docID*4+uint32(k))
				toks = append(toks, TextToken{Term: term, Position: pos})
				pos++
			}
		}
		if err := wPar.AddTokens(docID, toks); err != nil {
			t.Fatalf("AddTokens(%d): %v", docID, err)
		}
	}
	parData := buildTextV3Bytes(t, wPar)

	dra := &delayedReaderAt{
		ra:    bytes.NewReader(parData),
		delay: 10 * time.Millisecond,
	}
	rPar, err := OpenTextV3Reader(dra, int64(len(parData)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader(par): %v", err)
	}

	// Phrase Count (direct path: LookupTermsBatch + concurrent ReadPostingsBatch & ReadPositionsBatch).
	dra.reads.Store(0)
	dra.maxInFlight.Store(0)
	start := time.Now()
	cnt, err := rPar.Count(TextV3Phrase(phraseTerms, 0))
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Count(phrase): %v", err)
	}
	if cnt != numDocs/4 {
		t.Fatalf("Count(phrase)=%d want %d", cnt, numDocs/4)
	}
	if dra.maxInFlight.Load() < 2 {
		t.Fatalf("expected parallel ReadAt for 4-term phrase, maxInFlight=%d reads=%d", dra.maxInFlight.Load(), dra.reads.Load())
	}
	t.Logf("4-term phrase Count: reads=%d maxInFlight=%d elapsed=%v", dra.reads.Load(), dra.maxInFlight.Load(), elapsed)

	// Phrase via textV3PhraseIter (MinDoc > 0 bypasses direct path).
	dra.reads.Store(0)
	dra.maxInFlight.Store(0)
	cntSub, err := rPar.CountWithOptions(TextV3Phrase(phraseTerms, 0), TextV3ExecOptions{MinDoc: 4})
	if err != nil {
		t.Fatalf("CountWithOptions(phrase): %v", err)
	}
	if cntSub != numDocs/4-1 {
		t.Fatalf("CountWithOptions(phrase)=%d want %d", cntSub, numDocs/4-1)
	}
	if dra.maxInFlight.Load() < 2 {
		t.Fatalf("expected parallel ReadAt for phrase iter, maxInFlight=%d", dra.maxInFlight.Load())
	}

	// Multi-term AND, OR, NOT, MinMatch all exercise parallel reads.
	for _, tc := range []struct {
		name string
		expr TextV3Expr
		want uint64
	}{
		{"and", TextV3And(TextV3Term("aa_tok"), TextV3Term("gg_tok"), TextV3Term("mm_tok"), TextV3Term("tt_tok")), numDocs / 2},
		{"or", TextV3Or(TextV3Term("aa_tok"), TextV3Term("tt_tok")), numDocs / 2},
		{"not", TextV3Not(TextV3Term("aa_tok"), TextV3Term("tt_tok")), 0},
		{"minmatch", TextV3MinMatch(2, TextV3Term("aa_tok"), TextV3Term("gg_tok"), TextV3Term("tt_tok")), numDocs / 2},
	} {
		dra.reads.Store(0)
		dra.maxInFlight.Store(0)
		got, err := rPar.Count(tc.expr)
		if err != nil {
			t.Fatalf("Count(%s): %v", tc.name, err)
		}
		if got != tc.want {
			t.Fatalf("Count(%s)=%d want %d", tc.name, got, tc.want)
		}
		if dra.maxInFlight.Load() < 2 {
			t.Fatalf("expected parallel ReadAt for %s, maxInFlight=%d reads=%d", tc.name, dra.maxInFlight.Load(), dra.reads.Load())
		}
	}
}

func TestTextV3BitsetNotCountParity(t *testing.T) {
	corpus := buildTextV3SynthCorpus(t, 6, 150) // 900 docs spanning 15 uint64 bitset words

	exprs := []struct {
		name string
		expr TextV3Expr
	}{
		{"term_not_term", TextV3Not(TextV3Term("error"), TextV3Term("timeout"))},
		{"or2_not_term", TextV3Not(TextV3Or(TextV3Term("error"), TextV3Term("warning")), TextV3Term("timeout"))},
		{"or4_not_term", TextV3Not(TextV3Or(TextV3Term("error"), TextV3Term("warning"), TextV3Term("retry"), TextV3Term("reset")), TextV3Term("connection"))},
		{"term_not_or2", TextV3Not(TextV3Term("error"), TextV3Or(TextV3Term("timeout"), TextV3Term("critical")))},
		{"matchall_not_term", TextV3Not(TextV3MatchAll(), TextV3Term("error"))},
		{"matchall_not_or2", TextV3Not(TextV3MatchAll(), TextV3Or(TextV3Term("error"), TextV3Term("timeout")))},
		{"matchall_not_missing", TextV3Not(TextV3MatchAll(), TextV3Term("nonexistent_xyz"))},
		{"matchall_not_matchall", TextV3Not(TextV3MatchAll(), TextV3MatchAll())},
		{"term_not_missing", TextV3Not(TextV3Term("error"), TextV3Term("nonexistent_xyz"))},
		{"missing_not_term", TextV3Not(TextV3Term("nonexistent_xyz"), TextV3Term("error"))},
		{"and_not_term", TextV3Not(TextV3And(TextV3Term("error"), TextV3Term("connection")), TextV3Term("timeout"))},
		{"nested_not", TextV3Not(TextV3Not(TextV3Term("error"), TextV3Term("timeout")), TextV3Term("retry"))},
		{"and2_dense", TextV3And(TextV3Term("error"), TextV3Term("timeout"))},
		{"and4_dense", TextV3And(TextV3Term("error"), TextV3Term("timeout"), TextV3Term("connection"), TextV3Term("reset"))},
		{"or2_direct", TextV3Or(TextV3Term("deadlock"), TextV3Term("overflow"))},
		{"minmatch2_dense", TextV3MinMatch(2, TextV3Term("error"), TextV3Term("timeout"), TextV3Term("connection"), TextV3Term("warning"))},
	}

	optCases := []struct {
		name string
		opts TextV3ExecOptions
	}{
		{"unbounded", TextV3ExecOptions{}},
		{"single_word_mid", TextV3ExecOptions{MinDoc: 10, MaxDoc: 50, HasMaxDoc: true}},
		{"word_boundary_63_65", TextV3ExecOptions{MinDoc: 63, MaxDoc: 65, HasMaxDoc: true}},
		{"exact_word_64_128", TextV3ExecOptions{MinDoc: 64, MaxDoc: 128, HasMaxDoc: true}},
		{"multi_word_range", TextV3ExecOptions{MinDoc: 65, MaxDoc: 513, HasMaxDoc: true}},
		{"min_only", TextV3ExecOptions{MinDoc: 400}},
		{"max_only", TextV3ExecOptions{MaxDoc: 200, HasMaxDoc: true}},
		{"max_past_end", TextV3ExecOptions{MinDoc: 700, MaxDoc: 2000, HasMaxDoc: true}},
		{"empty_range", TextV3ExecOptions{MinDoc: 100, MaxDoc: 100, HasMaxDoc: true}},
	}

	for _, ec := range exprs {
		for _, oc := range optCases {
			got, err := corpus.reader.CountWithOptions(ec.expr, oc.opts)
			if err != nil {
				t.Fatalf("%s/%s: CountWithOptions error: %v", ec.name, oc.name, err)
			}
			// Cross-check against ForEach (which exercises streaming iterators) AND oracle.
			var foreachCount uint64
			if err := corpus.reader.ForEach(ec.expr, oc.opts, func(uint32) bool {
				foreachCount++
				return true
			}); err != nil {
				t.Fatalf("%s/%s: ForEach error: %v", ec.name, oc.name, err)
			}
			if got != foreachCount {
				t.Fatalf("%s/%s: CountWithOptions=%d != ForEach=%d", ec.name, oc.name, got, foreachCount)
			}
			want := uint64(len(corpus.oracleMatches(ec.expr, oc.opts)))
			if got != want {
				t.Fatalf("%s/%s: CountWithOptions=%d != oracle=%d", ec.name, oc.name, got, want)
			}
		}
	}
}
