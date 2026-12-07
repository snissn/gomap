package collections

import (
	"errors"
	"slices"
	"testing"
)

func TestAnalyzeTextToSinkParity2626(t *testing.T) {
	cases := []string{
		"",
		"Refund REFUND http_500 café",
		"  punctuation!!! separates--tokens 42 ",
		"emoji🙂split snake_case MIXED_Case",
	}
	for _, text := range cases {
		t.Run(text, func(t *testing.T) {
			want, err := AnalyzeText(TextAnalyzerSimple, text)
			if err != nil {
				t.Fatalf("AnalyzeText: %v", err)
			}
			var got []TextToken
			if err := AnalyzeTextToSink(TextAnalyzerSimple, text, TextTokenSinkFunc(func(token TextToken) error {
				got = append(got, token)
				return nil
			})); err != nil {
				t.Fatalf("AnalyzeTextToSink: %v", err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("sink tokens=%+v want %+v", got, want)
			}
		})
	}
}

func TestAnalyzeTextToSinkPropagatesSinkError2626(t *testing.T) {
	want := errors.New("stop")
	err := AnalyzeTextToSink(TextAnalyzerSimple, "refund policy", TextTokenSinkFunc(func(TextToken) error {
		return want
	}))
	if !errors.Is(err, want) {
		t.Fatalf("err=%v want %v", err, want)
	}
}

func TestAnalyzeTextIndexFieldUsesCompactAccumulator2626(t *testing.T) {
	var b []byte
	for i := 0; i < textTermAccumulatorInlineTerms+4; i++ {
		if i > 0 {
			b = append(b, ' ')
		}
		b = append(b, 't', byte('a'+i))
	}
	field, ok, err := analyzeTextIndexField(TextIndexDefinition{Analyzer: TextAnalyzerSimple, StorePositions: true, StoreOffsets: true}, "body", string(b))
	if err != nil || !ok {
		t.Fatalf("analyze field ok=%v err=%v", ok, err)
	}
	if field.Length != uint32(textTermAccumulatorInlineTerms+4) || len(field.Terms) != textTermAccumulatorInlineTerms+4 {
		t.Fatalf("field length=%d terms=%d", field.Length, len(field.Terms))
	}
	term := field.Terms["ta"]
	if term == nil || term.Frequency != 1 || !slices.Equal(term.Positions, []uint32{0}) || len(term.Offsets) != 1 {
		t.Fatalf("term ta=%+v", term)
	}
}

func TestSplitByNonAlphaBasicAndUnicode(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  []TextToken
	}{
		{
			name:  "empty",
			input: "",
			want:  []TextToken{},
		},
		{
			name:  "underscores_split",
			input: "HTTP_500 foo_bar_baz _lead_ ___",
			want: []TextToken{
				{Term: "http", Position: 0, StartOffset: 0, EndOffset: 4},
				{Term: "500", Position: 1, StartOffset: 5, EndOffset: 8},
				{Term: "foo", Position: 2, StartOffset: 9, EndOffset: 12},
				{Term: "bar", Position: 3, StartOffset: 13, EndOffset: 16},
				{Term: "baz", Position: 4, StartOffset: 17, EndOffset: 20},
				{Term: "lead", Position: 5, StartOffset: 22, EndOffset: 26},
			},
		},
		{
			name:  "camelCase_preserved",
			input: "processHTTPRequest v2 sha256",
			want: []TextToken{
				{Term: "processhttprequest", Position: 0, StartOffset: 0, EndOffset: 18},
				{Term: "v2", Position: 1, StartOffset: 19, EndOffset: 21},
				{Term: "sha256", Position: 2, StartOffset: 22, EndOffset: 28},
			},
		},
		{
			name:  "punctuation_and_unicode",
			input: "  Café-ÉCOLE! emoji🙂split_42  ",
			want: []TextToken{
				{Term: "café", Position: 0, StartOffset: 2, EndOffset: 7},
				{Term: "école", Position: 1, StartOffset: 8, EndOffset: 14},
				{Term: "emoji", Position: 2, StartOffset: 16, EndOffset: 21},
				{Term: "split", Position: 3, StartOffset: 25, EndOffset: 30},
				{Term: "42", Position: 4, StartOffset: 31, EndOffset: 33},
			},
		},
		{
			name:  "invalid_utf8_treated_as_separator",
			input: "abc\xffDEF",
			want: []TextToken{
				{Term: "abc", Position: 0, StartOffset: 0, EndOffset: 3},
				{Term: "def", Position: 1, StartOffset: 4, EndOffset: 7},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := AnalyzeText(TextAnalyzerSplitByNonAlpha, tc.input)
			if err != nil {
				t.Fatalf("AnalyzeText: %v", err)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got=%+v want=%+v", got, tc.want)
			}
			var sinkGot []TextToken
			if err := AnalyzeTextToSink(TextAnalyzerSplitByNonAlpha, tc.input, TextTokenSinkFunc(func(tok TextToken) error {
				sinkGot = append(sinkGot, tok)
				return nil
			})); err != nil {
				t.Fatalf("AnalyzeTextToSink: %v", err)
			}
			if len(sinkGot) == 0 && len(tc.want) == 0 {
				return
			}
			if !slices.Equal(sinkGot, tc.want) {
				t.Fatalf("sink got=%+v want=%+v", sinkGot, tc.want)
			}
		})
	}
}

func TestSplitByNonAlphaDoesNotChangeSimple(t *testing.T) {
	simpleTokens, err := AnalyzeText(TextAnalyzerSimple, "HTTP_500 snake_case")
	if err != nil {
		t.Fatalf("AnalyzeText(simple): %v", err)
	}
	wantSimple := []TextToken{
		{Term: "http_500", Position: 0, StartOffset: 0, EndOffset: 8},
		{Term: "snake_case", Position: 1, StartOffset: 9, EndOffset: 19},
	}
	if !slices.Equal(simpleTokens, wantSimple) {
		t.Fatalf("simple tokens=%+v want %+v", simpleTokens, wantSimple)
	}
}

func TestSplitByNonAlphaOptions(t *testing.T) {
	opts := &TextAnalyzerOptions{
		MaxTokenBytes: 4,
		StopWords:     []string{"the"},
	}
	got, err := AnalyzeTextWithOptions(TextAnalyzerSplitByNonAlpha, opts, "The toolong_ok_12345 end")
	if err != nil {
		t.Fatalf("AnalyzeTextWithOptions: %v", err)
	}
	want := []TextToken{
		{Term: "ok", Position: 2, StartOffset: 12, EndOffset: 14},
		{Term: "end", Position: 4, StartOffset: 21, EndOffset: 24},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got=%+v want %+v", got, want)
	}
}
