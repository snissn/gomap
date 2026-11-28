package collections

import "github.com/snissn/gomap/TreeDB/internal/memtable"

import "strings"

const (
	TextStemmerEnglish = "english"
	TextStemmerPorter2 = "porter2"
)

func normalizeTextStemmer(raw string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "":
		return "", nil
	case TextStemmerEnglish, TextStemmerPorter2:
		return TextStemmerEnglish, nil
	default:
		return "", ErrTextIndexUnavailable
	}
}

var englishStemmerExceptions1 = map[string]string{
	"skis":   "ski",
	"skies":  "sky",
	"dying":  "die",
	"lying":  "lie",
	"tying":  "tie",
	"idly":   "idl",
	"gently": "gentl",
	"ugly":   "ugli",
	"early":  "earli",
	"only":   "onli",
	"singly": "singl",
	"sky":    "sky",
	"news":   "news",
	"howe":   "howe",
	"atlas":  "atlas",
	"cosmos": "cosmos",
	"bias":   "bias",
	"andes":  "andes",
}

var englishStemmerExceptions2 = map[string]struct{}{
	"inning":  {},
	"outing":  {},
	"canning": {},
	"herring": {},
	"earring": {},
	"proceed": {},
	"exceed":  {},
	"succeed": {},
}

// stemEnglish implements the Snowball English (Porter2) stemming algorithm.
// Non-ASCII-alphabetic tokens (such as numeric literals or code tokens like
// "sha256" / "v2") and words of length <= 2 are returned unchanged.
func stemEnglish(word string) string {
	stemmed, _ := stemEnglishAdmitted(word, nil)
	return stemmed
}

func stemEnglishAdmitted(word string, admit func(uint64) error) (string, error) {
	n := len(word)
	if n <= 2 {
		return word, nil
	}
	for i := 0; i < n; i++ {
		c := word[i]
		if c < 'a' || c > 'z' {
			return word, nil
		}
	}
	if exc, ok := englishStemmerExceptions1[word]; ok {
		return exc, nil
	}

	var stackBuf [64]byte
	var b []byte
	if n+4 <= len(stackBuf) {
		b = append(stackBuf[:0], word...)
	} else {
		if admit != nil {
			if err := admit(memtable.COWAllocationCharge(uint64(n + 4))); err != nil {
				return "", err
			}
		}
		b = make([]byte, n, n+4)
		copy(b, word)
	}
	// Mark consonant 'y' as 'Y'.
	if b[0] == 'y' {
		b[0] = 'Y'
	}
	for i := 1; i < len(b); i++ {
		if b[i] == 'y' && isPorter2Vowel(b[i-1]) {
			b[i] = 'Y'
		}
	}

	// Compute R1 and R2 regions.
	r1 := len(b)
	switch {
	case hasBytesPrefix(b, "gener"):
		r1 = 5
	case hasBytesPrefix(b, "commun"):
		r1 = 6
	case hasBytesPrefix(b, "arsen"):
		r1 = 5
	default:
		r1 = porter2RegionStart(b, 0)
	}
	r2 := porter2RegionStart(b, r1)

	// Step 1a
	switch {
	case hasBytesSuffix(b, "sses"):
		b = b[:len(b)-2]
	case hasBytesSuffix(b, "ied") || hasBytesSuffix(b, "ies"):
		if len(b) > 4 {
			b = b[:len(b)-2]
		} else {
			b = b[:len(b)-1]
		}
	case hasBytesSuffix(b, "us") || hasBytesSuffix(b, "ss"):
		// do nothing
	case len(b) > 2 && b[len(b)-1] == 's':
		if hasPorter2Vowel(b[:len(b)-2]) {
			b = b[:len(b)-1]
		}
	}

	// Post-Step-1a invariant check
	if _, ok := englishStemmerExceptions2[string(b)]; ok {
		if string(b) == word {
			return word, nil
		}
		if admit != nil {
			if err := admit(memtable.COWAllocationCharge(uint64(len(b)))); err != nil {
				return "", err
			}
		}
		return string(b), nil
	}

	// Step 1b
	step1bStrip := false
	switch {
	case hasBytesSuffix(b, "eedly"):
		if len(b)-5 >= r1 {
			b = b[:len(b)-3]
		}
	case hasBytesSuffix(b, "ingly"):
		if hasPorter2Vowel(b[:len(b)-5]) {
			b = b[:len(b)-5]
			step1bStrip = true
		}
	case hasBytesSuffix(b, "edly"):
		if hasPorter2Vowel(b[:len(b)-4]) {
			b = b[:len(b)-4]
			step1bStrip = true
		}
	case hasBytesSuffix(b, "eed"):
		if len(b)-3 >= r1 {
			b = b[:len(b)-1]
		}
	case hasBytesSuffix(b, "ing"):
		if hasPorter2Vowel(b[:len(b)-3]) {
			b = b[:len(b)-3]
			step1bStrip = true
		}
	case hasBytesSuffix(b, "ed"):
		if hasPorter2Vowel(b[:len(b)-2]) {
			b = b[:len(b)-2]
			step1bStrip = true
		}
	}
	if step1bStrip {
		if hasBytesSuffix(b, "at") || hasBytesSuffix(b, "bl") || hasBytesSuffix(b, "iz") {
			b = append(b, 'e')
		} else if isPorter2Double(b) {
			b = b[:len(b)-1]
		} else if isPorter2ShortWord(b, r1) {
			b = append(b, 'e')
		}
	}

	// Step 1c: replace suffix y or Y by i if preceded by a non-vowel which is not the first letter.
	if len(b) > 2 && (b[len(b)-1] == 'y' || b[len(b)-1] == 'Y') && !isPorter2Vowel(b[len(b)-2]) {
		b[len(b)-1] = 'i'
	}

	// Step 2
	b = porter2Step2(b, r1)

	// Step 3
	b = porter2Step3(b, r1, r2)

	// Step 4
	b = porter2Step4(b, r2)

	// Step 5
	if len(b) > 0 {
		last := b[len(b)-1]
		if last == 'e' {
			stem := b[:len(b)-1]
			if len(stem) >= r2 || (len(stem) >= r1 && !endsWithPorter2ShortSyllable(stem)) {
				b = stem
			}
		} else if last == 'l' && len(b)-1 >= r2 && len(b) >= 2 && b[len(b)-2] == 'l' {
			b = b[:len(b)-1]
		}
	}

	for i := range b {
		if b[i] == 'Y' {
			b[i] = 'y'
		}
	}
	if string(b) == word {
		return word, nil
	}
	if admit != nil {
		if err := admit(memtable.COWAllocationCharge(uint64(len(b)))); err != nil {
			return "", err
		}
	}
	return string(b), nil
}

func isPorter2Vowel(c byte) bool {
	switch c {
	case 'a', 'e', 'i', 'o', 'u', 'y':
		return true
	default:
		return false
	}
}

func hasPorter2Vowel(b []byte) bool {
	for _, c := range b {
		if isPorter2Vowel(c) {
			return true
		}
	}
	return false
}

func porter2RegionStart(b []byte, start int) int {
	n := len(b)
	i := start
	for i < n && !isPorter2Vowel(b[i]) {
		i++
	}
	for i < n && isPorter2Vowel(b[i]) {
		i++
	}
	if i < n {
		return i + 1
	}
	return n
}

func isPorter2Double(b []byte) bool {
	n := len(b)
	if n < 2 || b[n-1] != b[n-2] {
		return false
	}
	switch b[n-1] {
	case 'b', 'd', 'f', 'g', 'm', 'n', 'p', 'r', 't':
		return true
	default:
		return false
	}
}

func isPorter2ValidLiEnding(c byte) bool {
	switch c {
	case 'c', 'd', 'e', 'g', 'h', 'k', 'm', 'n', 'r', 't':
		return true
	default:
		return false
	}
}

func endsWithPorter2ShortSyllable(b []byte) bool {
	n := len(b)
	if n == 2 {
		return isPorter2Vowel(b[0]) && !isPorter2Vowel(b[1])
	}
	if n >= 3 {
		last := b[n-1]
		if !isPorter2Vowel(last) && last != 'w' && last != 'x' && last != 'Y' &&
			isPorter2Vowel(b[n-2]) && !isPorter2Vowel(b[n-3]) {
			return true
		}
	}
	return false
}

func isPorter2ShortWord(b []byte, r1 int) bool {
	return len(b) <= r1 && endsWithPorter2ShortSyllable(b)
}

func hasBytesPrefix(b []byte, p string) bool {
	if len(b) < len(p) {
		return false
	}
	for i := 0; i < len(p); i++ {
		if b[i] != p[i] {
			return false
		}
	}
	return true
}

func hasBytesSuffix(b []byte, s string) bool {
	if len(b) < len(s) {
		return false
	}
	off := len(b) - len(s)
	for i := 0; i < len(s); i++ {
		if b[off+i] != s[i] {
			return false
		}
	}
	return true
}

func replaceBytesSuffix(b []byte, suffixLen int, repl string) []byte {
	b = b[:len(b)-suffixLen]
	return append(b, repl...)
}

type porter2Rule struct {
	suffix string
	repl   string
}

var porter2Step2Rules = []porter2Rule{
	{"ational", "ate"},
	{"tional", "tion"},
	{"enci", "ence"},
	{"anci", "ance"},
	{"abli", "able"},
	{"entli", "ent"},
	{"izer", "ize"},
	{"ization", "ize"},
	{"ation", "ate"},
	{"ator", "ate"},
	{"alism", "al"},
	{"aliti", "al"},
	{"alli", "al"},
	{"fulness", "ful"},
	{"ousli", "ous"},
	{"ousness", "ous"},
	{"iveness", "ive"},
	{"iviti", "ive"},
	{"biliti", "ble"},
	{"bli", "ble"},
	{"fulli", "ful"},
	{"lessli", "less"},
}

func porter2Step2(b []byte, r1 int) []byte {
	// Longest matching suffix wins.
	bestLen := 0
	bestRepl := ""
	bestSpecial := 0 // 1 = ogi, 2 = li
	for _, rule := range porter2Step2Rules {
		if len(rule.suffix) > bestLen && hasBytesSuffix(b, rule.suffix) {
			bestLen = len(rule.suffix)
			bestRepl = rule.repl
			bestSpecial = 0
		}
	}
	if 3 > bestLen && hasBytesSuffix(b, "ogi") {
		bestLen = 3
		bestRepl = "og"
		bestSpecial = 1
	}
	if 2 > bestLen && hasBytesSuffix(b, "li") {
		bestLen = 2
		bestRepl = ""
		bestSpecial = 2
	}
	if bestLen == 0 || len(b)-bestLen < r1 {
		return b
	}
	switch bestSpecial {
	case 1:
		if len(b) >= 4 && b[len(b)-4] == 'l' {
			return replaceBytesSuffix(b, 3, "og")
		}
		return b
	case 2:
		if len(b) >= 3 && isPorter2ValidLiEnding(b[len(b)-3]) {
			return b[:len(b)-2]
		}
		return b
	default:
		return replaceBytesSuffix(b, bestLen, bestRepl)
	}
}

var porter2Step3Rules = []porter2Rule{
	{"ational", "ate"},
	{"tional", "tion"},
	{"alize", "al"},
	{"icate", "ic"},
	{"iciti", "ic"},
	{"ical", "ic"},
	{"ful", ""},
	{"ness", ""},
}

func porter2Step3(b []byte, r1, r2 int) []byte {
	bestLen := 0
	bestRepl := ""
	isAtive := false
	for _, rule := range porter2Step3Rules {
		if len(rule.suffix) > bestLen && hasBytesSuffix(b, rule.suffix) {
			bestLen = len(rule.suffix)
			bestRepl = rule.repl
			isAtive = false
		}
	}
	if 5 > bestLen && hasBytesSuffix(b, "ative") {
		bestLen = 5
		bestRepl = ""
		isAtive = true
	}
	if bestLen == 0 || len(b)-bestLen < r1 {
		return b
	}
	if isAtive {
		if len(b)-5 >= r2 {
			return b[:len(b)-5]
		}
		return b
	}
	return replaceBytesSuffix(b, bestLen, bestRepl)
}

var porter2Step4Suffixes = []string{
	"ement", "ance", "ence", "able", "ible", "ment", "ant", "ent",
	"ism", "ate", "iti", "ous", "ive", "ize", "al", "er", "ic",
}

func porter2Step4(b []byte, r2 int) []byte {
	bestLen := 0
	isIon := false
	for _, suf := range porter2Step4Suffixes {
		if len(suf) > bestLen && hasBytesSuffix(b, suf) {
			bestLen = len(suf)
			isIon = false
		}
	}
	if 3 > bestLen && hasBytesSuffix(b, "ion") {
		bestLen = 3
		isIon = true
	}
	if bestLen == 0 || len(b)-bestLen < r2 {
		return b
	}
	if isIon {
		if len(b) >= 4 && (b[len(b)-4] == 's' || b[len(b)-4] == 't') {
			return b[:len(b)-3]
		}
		return b
	}
	return b[:len(b)-bestLen]
}
