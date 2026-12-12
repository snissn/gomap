package mongogateway

import (
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func TestPureLiteralAnchoredPrefixRegexParity(t *testing.T) {
	cases := []struct {
		pattern string
		opts    string
		wantLit bool
		match   []string
		noMatch []string
	}{
		{"^user00000000123", "", true, []string{"user00000000123@example.com", "user00000000123"}, []string{"auser00000000123", "user00000000124", ""}},
		{"^user00000000123", "s", true, []string{"user00000000123\nfoo"}, []string{"x\nuser00000000123"}},
		{"^user00000000123", "i", false, []string{"USER00000000123"}, []string{"other"}},
		{"^user00000000123", "m", false, []string{"x\nuser00000000123"}, []string{"other"}},
		{"^user.*123", "", false, []string{"userXYZ123"}, []string{"other"}},
		{"^user$", "", false, []string{"user"}, []string{"user1"}},
		{"^", "", false, []string{"anything"}, nil},
	}
	for _, tc := range cases {
		entry, err := compileCachedRegex(tc.pattern, tc.opts)
		if err != nil {
			t.Fatalf("compileCachedRegex(%q, %q): %v", tc.pattern, tc.opts, err)
		}
		if entry.pureLiteralPrefix != tc.wantLit {
			t.Fatalf("pattern=%q opts=%q pureLiteralPrefix=%v want %v", tc.pattern, tc.opts, entry.pureLiteralPrefix, tc.wantLit)
		}
		for _, s := range tc.match {
			rv := bson.RawValue{Type: bson.TypeString, Value: bsoncore.AppendString(nil, s)}
			if !valueMatchesCompiledRegex(rv, entry) {
				t.Fatalf("pattern=%q opts=%q should match %q", tc.pattern, tc.opts, s)
			}
		}
		for _, s := range tc.noMatch {
			rv := bson.RawValue{Type: bson.TypeString, Value: bsoncore.AppendString(nil, s)}
			if valueMatchesCompiledRegex(rv, entry) {
				t.Fatalf("pattern=%q opts=%q should NOT match %q", tc.pattern, tc.opts, s)
			}
		}
	}
}

func BenchmarkCompileAndMatchUniqueAnchoredRegex(b *testing.B) {
	patterns := make([]string, 4096)
	emails := make([]bson.RawValue, 4096)
	for i := range patterns {
		patterns[i] = fmt.Sprintf("^user%011d", i)
		emails[i] = bson.RawValue{
			Type:  bson.TypeString,
			Value: bsoncore.AppendString(nil, fmt.Sprintf("user%011d0@example.com", i)),
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := i & 4095
		e, err := compileCachedRegex(patterns[idx], "")
		if err != nil {
			b.Fatal(err)
		}
		if !valueMatchesCompiledRegex(emails[idx], e) {
			b.Fatal("expected match")
		}
	}
}
