package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"regexp"
	"regexp/syntax"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crc"
)

type lexFilterCountingReaderAt struct {
	data         []byte
	readCalls    atomic.Int64
	readBytes    atomic.Int64
	lexStartOff  uint64
	lexEndOff    uint64
	lexReadCalls atomic.Int64
	lexReadBytes atomic.Int64
}

func (c *lexFilterCountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off > int64(len(c.data)) {
		return 0, io.EOF
	}
	n := copy(p, c.data[off:])
	c.readCalls.Add(1)
	c.readBytes.Add(int64(n))
	uOff := uint64(off)
	uEnd := uOff + uint64(n)
	if c.lexEndOff > c.lexStartOff && uEnd > c.lexStartOff && uOff < c.lexEndOff {
		ovStart := uOff
		if ovStart < c.lexStartOff {
			ovStart = c.lexStartOff
		}
		ovEnd := uEnd
		if ovEnd > c.lexEndOff {
			ovEnd = c.lexEndOff
		}
		if ovEnd > ovStart {
			c.lexReadCalls.Add(1)
			c.lexReadBytes.Add(int64(ovEnd - ovStart))
		}
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (c *lexFilterCountingReaderAt) resetCounts() {
	c.readCalls.Store(0)
	c.readBytes.Store(0)
	c.lexReadCalls.Store(0)
	c.lexReadBytes.Store(0)
}

func buildSyntheticLexFilterCorpus(t testing.TB, noiseTokens int, opts TextV3WriterOptions) ([]byte, map[string][]uint32) {
	t.Helper()
	w := NewTextV3Writer(opts)
	oracle := make(map[string][]uint32)

	addDoc := func(docID uint32, terms []string) {
		toks := make([]TextToken, len(terms))
		seen := make(map[string]struct{}, len(terms))
		for i, term := range terms {
			toks[i] = TextToken{Term: term, Position: i}
			if _, ok := seen[term]; !ok {
				seen[term] = struct{}{}
				oracle[term] = append(oracle[term], docID)
			}
		}
		if err := w.AddTokens(docID, toks); err != nil {
			t.Fatalf("AddTokens(%d): %v", docID, err)
		}
	}

	var docID uint32
	// Deterministic high-cardinality hex / UUID / numeric noise tokens,
	// including a heavy concentration of 'c*' hex tokens to mirror Q19/Q27.
	const batchTerms = 8
	for i := 0; i < noiseTokens; i += batchTerms {
		terms := make([]string, 0, batchTerms)
		for j := 0; j < batchTerms && i+j < noiseTokens; j++ {
			k := uint64(i + j)
			switch (i + j) % 4 {
			case 0:
				// c-prefixed 16-char hex IDs
				terms = append(terms, fmt.Sprintf("c%015x", k*0x9e3779b97f4a7c15+1))
			case 1:
				// UUID-like hex tokens
				terms = append(terms, fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
					uint32(k*2654435761),
					uint16(k*40503),
					uint16(0x4000|(k&0x0fff)),
					uint16(0x8000|((k>>12)&0x3fff)),
					(k*0x517cc1b727220a95)&0xffffffffffff,
				))
			case 2:
				// Numeric IDs / timestamps
				terms = append(terms, fmt.Sprintf("%012d", 170000000000+k*7919))
			case 3:
				// General hex hashes
				terms = append(terms, fmt.Sprintf("%016x", k*0xbf58476d1ce4e5b9+0x12345))
			}
		}
		addDoc(docID, terms)
		docID++
	}

	// English log terms, mixed-case, punctuation, and non-ASCII terms.
	englishDocs := [][]string{
		{"connection", "timeout", "retry", "order"},
		{"disconnected", "reconnect", "connector", "orders"},
		{"cache", "caches", "cached", "cacher", "cuche"},
		{"charge", "charged", "charging", "charger", "ord"},
		{"ordered", "preorder", "request", "response"},
		{"foo", "bar", "baz", "ab", "b"},
		{"CACHE", "CaChE", "Cache", "CONNECTION"},
		{"café", "über", "naïve", "file/path_name.log-1"},
		{"action", "validation", "notification", "connection"},
	}
	for _, terms := range englishDocs {
		addDoc(docID, terms)
		docID++
	}

	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	return buf.Bytes(), oracle
}

func collectTextV3Docs(r *TextV3Reader, expr TextV3Expr) ([]uint32, error) {
	var docs []uint32
	err := r.ForEach(expr, TextV3ExecOptions{}, func(docID uint32) bool {
		docs = append(docs, docID)
		return true
	})
	return docs, err
}

func oracleDocIDs(oracle map[string][]uint32, match func(string) bool) []uint32 {
	seen := make(map[uint32]struct{})
	for term, docs := range oracle {
		if match(term) {
			for _, d := range docs {
				seen[d] = struct{}{}
			}
		}
	}
	out := make([]uint32, 0, len(seen))
	for d := range seen {
		out = append(out, d)
	}
	slices.Sort(out)
	return out
}

func TestTextV3ExtractSyntaxRequiredLiterals(t *testing.T) {
	cases := []struct {
		pattern string
		want    []string
	}{
		{"c.che", []string{"c", "che"}},
		{"charg.*", []string{"charg"}},
		{"ord(er|ers)?", []string{"ord"}},
		{"foo|bar", nil},
		{"a?b", []string{"b"}},
		{"(?i)cache", nil},
		{"(foo)(bar)", []string{"foobar"}},
		{"a{0,3}b", []string{"b"}},
		{"a+b", []string{"a", "b"}},
		{"^.*nnec.*$", []string{"nnec"}},
		{".\uFFFD", nil},
		{"foo\uFFFDbar", []string{"foo", "bar"}},
		{"\uFFFD", nil},
	}
	for _, tc := range cases {
		syn, err := syntax.Parse(tc.pattern, syntax.Perl)
		if err != nil {
			t.Fatalf("Parse(%q): %v", tc.pattern, err)
		}
		got := extractSyntaxRequiredLiterals(syn.Simplify())
		if !slices.Equal(got, tc.want) {
			t.Errorf("extractSyntaxRequiredLiterals(%q) = %v, want %v", tc.pattern, got, tc.want)
		}
	}
}

func TestTextV3LexFilterParityOracle(t *testing.T) {
	configs := []struct {
		name string
		opts TextV3WriterOptions
	}{
		{
			name: "uncompressed_64",
			opts: TextV3WriterOptions{
				LexiconBlockTerms:       64,
				BuildLexiconBlockFilter: true,
			},
		},
		{
			name: "minlz_256_hotterms",
			opts: TextV3WriterOptions{
				CompressLexiconMinLZ:    true,
				FooterMinDocFreq:        2,
				BuildLexiconBlockFilter: true,
			},
		},
		{
			name: "zstd_256",
			opts: TextV3WriterOptions{
				CompressLexicon:         true,
				BuildLexiconBlockFilter: true,
			},
		},
	}

	for _, cfg := range configs {
		t.Run(cfg.name, func(t *testing.T) {
			data, oracle := buildSyntheticLexFilterCorpus(t, 12000, cfg.opts)
			r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatalf("OpenTextV3Reader: %v", err)
			}
			if !r.hasLexBlockFilter() {
				t.Fatalf("expected hasLexBlockFilter() == true")
			}

			type queryCase struct {
				name  string
				expr  TextV3Expr
				match func(string) bool
			}
			queries := []queryCase{
				{"infix_nnec", TextV3Infix("nnec"), func(s string) bool { return strings.Contains(s, "nnec") }},
				{"infix_che", TextV3Infix("che"), func(s string) bool { return strings.Contains(s, "che") }},
				{"infix_ord", TextV3Infix("ord"), func(s string) bool { return strings.Contains(s, "ord") }},
				{"infix_nonascii", TextV3Infix("café"), func(s string) bool { return strings.Contains(s, "café") }},
				{"infix_punct", TextV3Infix("path_name.log-1"), func(s string) bool { return strings.Contains(s, "path_name.log-1") }},
				{"infix_miss", TextV3Infix("zzzznotfound"), func(s string) bool { return strings.Contains(s, "zzzznotfound") }},
				{"infix_empty", TextV3Infix(""), func(s string) bool { return true }},
				{"suffix_tion", TextV3Suffix("tion"), func(s string) bool { return strings.HasSuffix(s, "tion") }},
				{"suffix_ed", TextV3Suffix("ed"), func(s string) bool { return strings.HasSuffix(s, "ed") }},
				{"suffix_nonascii", TextV3Suffix("über"), func(s string) bool { return strings.HasSuffix(s, "über") }},
				{"suffix_empty", TextV3Suffix(""), func(s string) bool { return true }},
				{"prefix_c", TextV3Prefix("c"), func(s string) bool { return strings.HasPrefix(s, "c") }},
				{"prefix_conn", TextV3Prefix("conn"), func(s string) bool { return strings.HasPrefix(s, "conn") }},
			}

			regexPatterns := []string{
				"c.che",
				"charg.*",
				"ord(er|ers)?",
				"foo|bar",
				"a?b",
				"(?i)cache",
				".*nnec.*",
				"(re)?connect(ion|or)?",
				"caf.+",
				"CACHE",
			}
			for _, pat := range regexPatterns {
				re := regexp.MustCompile("^(?:" + pat + ")$")
				queries = append(queries, queryCase{
					name:  "regexp_" + pat,
					expr:  TextV3Regexp(pat),
					match: re.MatchString,
				})
			}

			for _, qc := range queries {
				want := oracleDocIDs(oracle, qc.match)
				got, err := collectTextV3Docs(r, qc.expr)
				if err != nil {
					t.Fatalf("ForEach(%s): %v", qc.name, err)
				}
				if !slices.Equal(got, want) {
					t.Errorf("query %s mismatch: got %d docs (%v), want %d docs (%v)",
						qc.name, len(got), got[:min(10, len(got))], len(want), want[:min(10, len(want))])
				}
			}
		})
	}
}

func TestTextV3LexFilterByteReduction(t *testing.T) {
	// Use 80,000 high-cardinality noise tokens (~1.3 MiB compressed lexicon) so
	// the lexicon far exceeds both the 64 KiB initial tail cache and the 64 KiB
	// read-coalescing gap, matching a realistic OTel split where non-matching
	// hex/UUID blocks span hundreds of KiB between English terms.
	data, oracle := buildSyntheticLexFilterCorpus(t, 80000, TextV3WriterOptions{
		CompressLexiconMinLZ:    true,
		BuildLexiconBlockFilter: true,
	})

	cra := &lexFilterCountingReaderAt{data: data}
	r, err := OpenTextV3Reader(cra, int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	if r.cachedLexicon != nil {
		t.Fatalf("expected lexicon (%d bytes) to exceed 64 KiB tail cache", r.lexiconLen)
	}
	cra.lexStartOff = r.lexiconOff
	cra.lexEndOff = r.lexiconOff + r.lexiconLen

	// 1. Q27: Infix("nnec") vs unfiltered ScanLexiconAll
	cra.resetCounts()
	var unfilteredQ27 []string
	if err := r.ScanLexiconAll(func(info TextV3TermInfo) (bool, error) {
		if strings.Contains(info.Term, "nnec") {
			unfilteredQ27 = append(unfilteredQ27, info.Term)
		}
		return true, nil
	}); err != nil {
		t.Fatalf("ScanLexiconAll: %v", err)
	}
	unfilteredQ27Bytes := cra.lexReadBytes.Load()

	cra.resetCounts()
	var filteredQ27 []string
	if err := r.ScanLexiconFiltered("", []string{"nnec"}, func(info TextV3TermInfo) (bool, error) {
		if strings.Contains(info.Term, "nnec") {
			filteredQ27 = append(filteredQ27, info.Term)
		}
		return true, nil
	}); err != nil {
		t.Fatalf("ScanLexiconFiltered(Q27): %v", err)
	}
	filteredQ27Bytes := cra.lexReadBytes.Load()
	if !slices.Equal(filteredQ27, unfilteredQ27) || len(filteredQ27) == 0 {
		t.Fatalf("Q27 parity mismatch: got %v want %v", filteredQ27, unfilteredQ27)
	}
	q27Reduction := 100.0 * (1.0 - float64(filteredQ27Bytes)/float64(unfilteredQ27Bytes))
	t.Logf("Q27 Infix(\"nnec\"): unfiltered=%d B, filtered=%d B (%.2f%% reduction, %.1fx fewer bytes)",
		unfilteredQ27Bytes, filteredQ27Bytes, q27Reduction, float64(unfilteredQ27Bytes)/float64(max(filteredQ27Bytes, 1)))
	if q27Reduction < 90.0 {
		t.Errorf("Q27 byte reduction %.2f%% < 90%% gate (unfiltered=%d, filtered=%d)", q27Reduction, unfilteredQ27Bytes, filteredQ27Bytes)
	}

	// 2. Q19: Regexp("c.che") vs unfiltered ScanLexiconPrefix("c")
	reQ19 := regexp.MustCompile("^(?:c.che)$")
	cra.resetCounts()
	var unfilteredQ19 []string
	if err := r.ScanLexiconPrefix("c", func(info TextV3TermInfo) (bool, error) {
		if reQ19.MatchString(info.Term) {
			unfilteredQ19 = append(unfilteredQ19, info.Term)
		}
		return true, nil
	}); err != nil {
		t.Fatalf("ScanLexiconPrefix: %v", err)
	}
	unfilteredQ19Bytes := cra.lexReadBytes.Load()

	cra.resetCounts()
	var filteredQ19 []string
	if err := r.ScanLexiconFiltered("c", []string{"c", "che"}, func(info TextV3TermInfo) (bool, error) {
		if reQ19.MatchString(info.Term) {
			filteredQ19 = append(filteredQ19, info.Term)
		}
		return true, nil
	}); err != nil {
		t.Fatalf("ScanLexiconFiltered(Q19): %v", err)
	}
	filteredQ19Bytes := cra.lexReadBytes.Load()
	if !slices.Equal(filteredQ19, unfilteredQ19) || len(filteredQ19) == 0 {
		t.Fatalf("Q19 parity mismatch: got %v want %v", filteredQ19, unfilteredQ19)
	}
	q19Reduction := 100.0 * (1.0 - float64(filteredQ19Bytes)/float64(unfilteredQ19Bytes))
	t.Logf("Q19 Regexp(\"c.che\"): unfiltered=%d B, filtered=%d B (%.2f%% reduction, %.1fx fewer bytes)",
		unfilteredQ19Bytes, filteredQ19Bytes, q19Reduction, float64(unfilteredQ19Bytes)/float64(max(filteredQ19Bytes, 1)))
	if q19Reduction < 90.0 {
		t.Errorf("Q19 byte reduction %.2f%% < 90%% gate (unfiltered=%d, filtered=%d)", q19Reduction, unfilteredQ19Bytes, filteredQ19Bytes)
	}

	// Verify end-to-end ForEach matches oracle.
	gotDocs, err := collectTextV3Docs(r, TextV3Infix("nnec"))
	if err != nil {
		t.Fatalf("ForEach(Q27): %v", err)
	}
	wantDocs := oracleDocIDs(oracle, func(s string) bool { return strings.Contains(s, "nnec") })
	if !slices.Equal(gotDocs, wantDocs) {
		t.Fatalf("Execute(Q27) mismatch: got %v want %v", gotDocs, wantDocs)
	}
}

func TestTextV3LexFilterMalformedUTF8Regexp(t *testing.T) {
	for _, withFilter := range []bool{false, true} {
		name := "unfiltered"
		if withFilter {
			name = "filtered"
		}
		t.Run(name, func(t *testing.T) {
			w := NewTextV3Writer(TextV3WriterOptions{
				BuildLexiconBlockFilter: withFilter,
			})
			if err := w.AddTokens(0, []TextToken{{Term: "a\xff", Position: 0}}); err != nil {
				t.Fatalf("AddTokens(0): %v", err)
			}
			if err := w.AddTokens(1, []TextToken{{Term: "foo\xffbar", Position: 0}}); err != nil {
				t.Fatalf("AddTokens(1): %v", err)
			}
			if err := w.AddTokens(2, []TextToken{{Term: "hello", Position: 0}}); err != nil {
				t.Fatalf("AddTokens(2): %v", err)
			}
			var buf bytes.Buffer
			if _, err := w.WriteTo(&buf); err != nil {
				t.Fatalf("WriteTo: %v", err)
			}
			r, err := OpenTextV3Reader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatalf("OpenTextV3Reader: %v", err)
			}

			got, err := collectTextV3Docs(r, TextV3Regexp(".\uFFFD"))
			if err != nil {
				t.Fatalf("ForEach(.\\uFFFD): %v", err)
			}
			if !slices.Equal(got, []uint32{0}) {
				t.Fatalf("TextV3Regexp(.\\uFFFD) = %v, want [0]", got)
			}

			got2, err := collectTextV3Docs(r, TextV3Regexp("foo\uFFFDbar"))
			if err != nil {
				t.Fatalf("ForEach(foo\\uFFFDbar): %v", err)
			}
			if !slices.Equal(got2, []uint32{1}) {
				t.Fatalf("TextV3Regexp(foo\\uFFFDbar) = %v, want [1]", got2)
			}
		})
	}
}

func TestTextV3LexFilterEmptyIndex(t *testing.T) {
	w := NewTextV3Writer(TextV3WriterOptions{BuildLexiconBlockFilter: true})
	var buf bytes.Buffer
	if _, err := w.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo empty: %v", err)
	}
	r, err := OpenTextV3Reader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenTextV3Reader empty: %v", err)
	}
	if err := r.ScanLexiconFiltered("", []string{"abc"}, func(TextV3TermInfo) (bool, error) {
		t.Fatal("unexpected callback on empty index")
		return false, nil
	}); err != nil {
		t.Fatalf("ScanLexiconFiltered empty: %v", err)
	}
}

func TestTextV3LexFilterCorrupt(t *testing.T) {
	data, _ := buildSyntheticLexFilterCorpus(t, 2000, TextV3WriterOptions{
		CompressLexiconMinLZ:    true,
		BuildLexiconBlockFilter: true,
	})
	baseReader, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	filterOff := baseReader.lexFilterOff
	filterLen := baseReader.lexFilterLen
	if filterLen < textV3LexFilterHeaderBytes {
		t.Fatalf("unexpected filterLen=%d", filterLen)
	}

	t.Run("unknown_codec", func(t *testing.T) {
		bad := slices.Clone(data)
		bad[filterOff] = 0x7f
		r, err := OpenTextV3Reader(bytes.NewReader(bad), int64(len(bad)))
		if err != nil {
			t.Fatalf("OpenTextV3Reader: %v", err)
		}
		err = r.ScanLexiconFiltered("", []string{"nnec"}, func(TextV3TermInfo) (bool, error) { return true, nil })
		if !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("expected ErrTextV3Corrupt, got %v", err)
		}
	})

	t.Run("rawlen_mismatch", func(t *testing.T) {
		bad := slices.Clone(data)
		binary.LittleEndian.PutUint32(bad[filterOff+1:filterOff+5], 123456)
		r, err := OpenTextV3Reader(bytes.NewReader(bad), int64(len(bad)))
		if err != nil {
			t.Fatalf("OpenTextV3Reader: %v", err)
		}
		err = r.ScanLexiconFiltered("", []string{"nnec"}, func(TextV3TermInfo) (bool, error) { return true, nil })
		if !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("expected ErrTextV3Corrupt, got %v", err)
		}
	})

	t.Run("corrupt_payload", func(t *testing.T) {
		bad := slices.Clone(data)
		// Flip bytes inside payload
		for i := filterOff + textV3LexFilterHeaderBytes; i < filterOff+filterLen; i++ {
			bad[i] ^= 0xff
		}
		r, err := OpenTextV3Reader(bytes.NewReader(bad), int64(len(bad)))
		if err != nil {
			t.Fatalf("OpenTextV3Reader: %v", err)
		}
		// Only fails if MinLZ codec was used (payload > 128B); assert decode error when codec == MinLZ.
		if bad[filterOff] == textV3PosCodecMinLZ {
			err = r.ScanLexiconFiltered("", []string{"nnec"}, func(TextV3TermInfo) (bool, error) { return true, nil })
			if !errors.Is(err, ErrTextV3Corrupt) {
				t.Fatalf("expected ErrTextV3Corrupt on corrupt MinLZ payload, got %v", err)
			}
		}
	})

	t.Run("corrupt_footer_bounds", func(t *testing.T) {
		bad := slices.Clone(data)
		trailerOff := len(bad) - textV3TrailerSize
		footerOff := int(binary.LittleEndian.Uint64(bad[trailerOff : trailerOff+8]))
		footerLen := int(binary.LittleEndian.Uint32(bad[trailerOff+8 : trailerOff+12]))
		// Corrupt lexFilterLen (last 8 bytes of footer) and recompute footer+trailer CRCs.
		binary.LittleEndian.PutUint64(bad[footerOff+footerLen-8:footerOff+footerLen], filterLen+1)
		footerCRC := crc.ChecksumCastagnoli(bad[footerOff : footerOff+footerLen])
		binary.LittleEndian.PutUint32(bad[trailerOff+12:trailerOff+16], footerCRC)
		var crcIn [20]byte
		copy(crcIn[0:16], bad[trailerOff:trailerOff+16])
		copy(crcIn[16:20], bad[trailerOff+20:trailerOff+24])
		binary.LittleEndian.PutUint32(bad[trailerOff+16:trailerOff+20], crc.ChecksumCastagnoli(crcIn[:]))

		_, err := OpenTextV3Reader(bytes.NewReader(bad), int64(len(bad)))
		if !errors.Is(err, ErrTextV3Corrupt) {
			t.Fatalf("expected ErrTextV3Corrupt on invalid footer lexFilterLen, got %v", err)
		}
	})
}

func TestTextV3LexFilterConcurrentRace(t *testing.T) {
	data, oracle := buildSyntheticLexFilterCorpus(t, 12000, TextV3WriterOptions{
		CompressLexiconMinLZ:    true,
		BuildLexiconBlockFilter: true,
	})
	r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}
	wantQ27 := oracleDocIDs(oracle, func(s string) bool { return strings.Contains(s, "nnec") })
	wantQ19 := oracleDocIDs(oracle, func(s string) bool { return regexp.MustCompile("^(?:c.che)$").MatchString(s) })

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers*2)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 5; iter++ {
				if (id+iter)%2 == 0 {
					got, err := collectTextV3Docs(r, TextV3Infix("nnec"))
					if err != nil {
						errs <- err
						return
					}
					if !slices.Equal(got, wantQ27) {
						errs <- fmt.Errorf("worker %d Q27 mismatch", id)
						return
					}
				} else {
					got, err := collectTextV3Docs(r, TextV3Regexp("c.che"))
					if err != nil {
						errs <- err
						return
					}
					if !slices.Equal(got, wantQ19) {
						errs <- fmt.Errorf("worker %d Q19 mismatch", id)
						return
					}
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func BenchmarkTextV3LexFilter(b *testing.B) {
	data, _ := buildSyntheticLexFilterCorpus(b, 24000, TextV3WriterOptions{
		CompressLexiconMinLZ:    true,
		BuildLexiconBlockFilter: true,
	})
	r, err := OpenTextV3Reader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		b.Fatalf("OpenTextV3Reader: %v", err)
	}

	b.Run("Q27_Infix_nnec_Unfiltered", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			count := 0
			if err := r.ScanLexiconAll(func(info TextV3TermInfo) (bool, error) {
				if strings.Contains(info.Term, "nnec") {
					count++
				}
				return true, nil
			}); err != nil {
				b.Fatal(err)
			}
			if count == 0 {
				b.Fatal("expected matches")
			}
		}
	})

	b.Run("Q27_Infix_nnec_Filtered", func(b *testing.B) {
		// Warm lazy filter cache before timing steady-state scans.
		if _, err := r.loadLexBlockFilters(); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			count := 0
			if err := r.ScanLexiconFiltered("", []string{"nnec"}, func(info TextV3TermInfo) (bool, error) {
				if strings.Contains(info.Term, "nnec") {
					count++
				}
				return true, nil
			}); err != nil {
				b.Fatal(err)
			}
			if count == 0 {
				b.Fatal("expected matches")
			}
		}
	})

	b.Run("Q19_Regexp_cche_Unfiltered", func(b *testing.B) {
		re := regexp.MustCompile("^(?:c.che)$")
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			count := 0
			if err := r.ScanLexiconPrefix("c", func(info TextV3TermInfo) (bool, error) {
				if re.MatchString(info.Term) {
					count++
				}
				return true, nil
			}); err != nil {
				b.Fatal(err)
			}
			if count == 0 {
				b.Fatal("expected matches")
			}
		}
	})

	b.Run("Q19_Regexp_cche_Filtered", func(b *testing.B) {
		re := regexp.MustCompile("^(?:c.che)$")
		if _, err := r.loadLexBlockFilters(); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			count := 0
			if err := r.ScanLexiconFiltered("c", []string{"c", "che"}, func(info TextV3TermInfo) (bool, error) {
				if re.MatchString(info.Term) {
					count++
				}
				return true, nil
			}); err != nil {
				b.Fatal(err)
			}
			if count == 0 {
				b.Fatal("expected matches")
			}
		}
	})

	b.Run("FilterMayMatch", func(b *testing.B) {
		var blk textV3LexBlockFilter
		blk.addTerm("connection")
		blk.addTerm("disconnected")
		qf := buildTextV3LexBlockQueryFilter([]string{"nnec"})
		b.ResetTimer()
		b.ReportAllocs()
		var sink bool
		for i := 0; i < b.N; i++ {
			sink = blk.mayMatch(qf)
		}
		if !sink {
			b.Fatal("expected match")
		}
	})
}
