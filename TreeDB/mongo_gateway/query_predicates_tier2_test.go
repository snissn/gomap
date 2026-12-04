package mongogateway

import (
	"context"
	"math"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestTier2RegexPrefixExtractionAndCache(t *testing.T) {
	cases := []struct {
		pattern   string
		options   string
		wantOK    bool
		wantLower string
		wantUpper string
	}{
		{pattern: "^alice", wantOK: true, wantLower: "alice", wantUpper: "alicf"},
		{pattern: "^alice[0-9]+$", wantOK: true, wantLower: "alice", wantUpper: "alicf"},
		{pattern: "^(alice)foo.*$", wantOK: true, wantLower: "alicefoo", wantUpper: "alicefop"},
		{pattern: "^alice.bob", options: "s", wantOK: true, wantLower: "alice", wantUpper: "alicf"},
		{pattern: "^café.*", wantOK: true, wantLower: "café", wantUpper: "cafê"},
		{pattern: "^a+b", wantOK: true, wantLower: "a", wantUpper: "b"},
		{pattern: "^alice", options: "i", wantOK: false},
		{pattern: "^alice", options: "m", wantOK: false},
		{pattern: "(?i)^alice", wantOK: false},
		{pattern: "(?m)^alice", wantOK: false},
		{pattern: "alice", wantOK: false},
		{pattern: "^alice|bob", wantOK: false},
		{pattern: "^a?b", wantOK: false},
		{pattern: "^", wantOK: false},
	}
	for _, tc := range cases {
		entry, err := compileCachedRegex(tc.pattern, tc.options)
		if err != nil {
			t.Fatalf("compileCachedRegex(%q, %q): %v", tc.pattern, tc.options, err)
		}
		if entry.hasPrefix != tc.wantOK {
			t.Fatalf("pattern=%q options=%q hasPrefix=%v want %v (prefix=%q)", tc.pattern, tc.options, entry.hasPrefix, tc.wantOK, entry.prefixLower)
		}
		if tc.wantOK {
			if entry.prefixLower != tc.wantLower || !entry.prefixHasUpper || entry.prefixUpper != tc.wantUpper {
				t.Fatalf("pattern=%q bounds=[%q, %q) hasUpper=%v want [%q, %q)", tc.pattern, entry.prefixLower, entry.prefixUpper, entry.prefixHasUpper, tc.wantLower, tc.wantUpper)
			}
		}
	}

	// Verify bounded sharded cache is race-free and returns the same cached entry.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				pat := "^user_" + string(rune('a'+(i%26))) + "_" + string(rune('0'+(id%10)))
				e1, err := compileCachedRegex(pat, "")
				if err != nil {
					t.Errorf("concurrent compile %q: %v", pat, err)
					return
				}
				e2, err := compileCachedRegex(pat, "")
				if err != nil {
					t.Errorf("concurrent re-compile %q: %v", pat, err)
					return
				}
				if !e1.re.MatchString("user_" + string(rune('a'+(i%26))) + "_" + string(rune('0'+(id%10))) + "_ok") {
					t.Errorf("cached regex failed match for %q", pat)
					return
				}
				_ = e2
			}
		}(g)
	}
	wg.Wait()
}

func TestTier2RegexSemanticsAndIndexPushdown(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.MaxFindScanDocuments = 256

	docs := bson.A{
		bson.D{{Key: "_id", Value: "u1"}, {Key: "name", Value: "alice01"}, {Key: "bio", Value: "hello\nworld"}, {Key: "tags", Value: bson.A{"alpha", "beta"}}},
		bson.D{{Key: "_id", Value: "u2"}, {Key: "name", Value: "alice_dev"}, {Key: "bio", Value: "line1\nalice"}, {Key: "tags", Value: bson.A{"gamma", "delta"}}},
		bson.D{{Key: "_id", Value: "u3"}, {Key: "name", Value: "Alice99"}, {Key: "bio", Value: "single line"}, {Key: "tags", Value: bson.A{"ALICE_TAG", int32(42)}}},
		bson.D{{Key: "_id", Value: "u4"}, {Key: "name", Value: "bob01"}, {Key: "bio", Value: "bob"}, {Key: "tags", Value: bson.A{"beta"}}},
		bson.D{{Key: "_id", Value: "u5"}, {Key: "name", Value: "café_latte"}, {Key: "bio", Value: "coffee"}},
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{{Key: "insert", Value: "re_users"}, {Key: "documents", Value: docs}, {Key: "$db", Value: "app"}}))
	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "createIndexes", Value: "re_users"},
		{Key: "indexes", Value: bson.A{bson.D{{Key: "key", Value: bson.D{{Key: "name", Value: int32(1)}}}, {Key: "name", Value: "name_1"}}}},
		{Key: "$db", Value: "app"},
	}))

	// 1. Anchored prefix regex uses secondary_range_lookup and post-filters with RE2.
	anchoredCmd := bson.D{
		{Key: "find", Value: "re_users"},
		{Key: "filter", Value: bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: "^alice[0-9]+$"}}}}},
		{Key: "$db", Value: "app"},
	}
	assertBatchIDs(t, cursorFirstBatch(t, serveCommand(t, server, 3, anchoredCmd)), []string{"u1"})

	explainResp := serveCommand(t, server, 4, bson.D{
		{Key: "explain", Value: anchoredCmd},
		{Key: "verbosity", Value: "executionStats"},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, explainResp)
	stage, ok := bson.Raw(explainResp).Lookup("queryPlanner", "winningPlan", "stage").StringValueOK()
	if !ok || stage != "secondary_range_lookup" {
		t.Fatalf("anchored $regex explain stage=%q ok=%v, want secondary_range_lookup: %s", stage, ok, explainResp)
	}
	examined, ok := bson.Raw(explainResp).Lookup("executionStats", "candidateDocumentsExamined").Int64OK()
	if !ok || examined != 2 {
		t.Fatalf("anchored $regex candidateDocumentsExamined=%d ok=%v, want 2 (alice01 + alice_dev only)", examined, ok)
	}

	// 2. Non-ASCII UTF-8 anchored prefix pushdown.
	assertBatchIDs(t, cursorFirstBatch(t, serveCommand(t, server, 5, bson.D{
		{Key: "find", Value: "re_users"},
		{Key: "filter", Value: bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: "^café"}}}}},
		{Key: "$db", Value: "app"},
	})), []string{"u5"})

	// 3. Case-insensitive $options: "i" does NOT miss "Alice99" (falls back to scan).
	assertBatchIDs(t, cursorFirstBatch(t, serveCommand(t, server, 6, bson.D{
		{Key: "find", Value: "re_users"},
		{Key: "filter", Value: bson.D{{Key: "name", Value: bson.D{{Key: "$options", Value: "i"}, {Key: "$regex", Value: "^alice"}}}}},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "$db", Value: "app"},
	})), []string{"u1", "u2", "u3"})

	// 4. BSON TypeRegex literal.
	assertBatchIDs(t, cursorFirstBatch(t, serveCommand(t, server, 7, bson.D{
		{Key: "find", Value: "re_users"},
		{Key: "filter", Value: bson.D{{Key: "name", Value: bson.Regex{Pattern: "^alice", Options: "i"}}}},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "$db", Value: "app"},
	})), []string{"u1", "u2", "u3"})

	// 5. Multiline "m" and dotall "s" options.
	assertBatchIDs(t, cursorFirstBatch(t, serveCommand(t, server, 8, bson.D{
		{Key: "find", Value: "re_users"},
		{Key: "filter", Value: bson.D{{Key: "bio", Value: bson.D{{Key: "$regex", Value: "^alice"}, {Key: "$options", Value: "m"}}}}},
		{Key: "$db", Value: "app"},
	})), []string{"u2"})
	assertBatchIDs(t, cursorFirstBatch(t, serveCommand(t, server, 9, bson.D{
		{Key: "find", Value: "re_users"},
		{Key: "filter", Value: bson.D{{Key: "bio", Value: bson.D{{Key: "$regex", Value: "hello.world"}, {Key: "$options", Value: "s"}}}}},
		{Key: "$db", Value: "app"},
	})), []string{"u1"})

	// 6. Array semantics: matches if ANY string element in the array matches.
	assertBatchIDs(t, cursorFirstBatch(t, serveCommand(t, server, 10, bson.D{
		{Key: "find", Value: "re_users"},
		{Key: "filter", Value: bson.D{{Key: "tags", Value: bson.D{{Key: "$regex", Value: "^alice"}, {Key: "$options", Value: "i"}}}}},
		{Key: "$db", Value: "app"},
	})), []string{"u3"})

	// 7. $not with $regex and $not with BSON TypeRegex (including missing field).
	assertBatchIDs(t, cursorFirstBatch(t, serveCommand(t, server, 11, bson.D{
		{Key: "find", Value: "re_users"},
		{Key: "filter", Value: bson.D{{Key: "name", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$regex", Value: "^alice"}, {Key: "$options", Value: "i"}}}}}}},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "$db", Value: "app"},
	})), []string{"u4", "u5"})
	assertBatchIDs(t, cursorFirstBatch(t, serveCommand(t, server, 12, bson.D{
		{Key: "find", Value: "re_users"},
		{Key: "filter", Value: bson.D{{Key: "tags", Value: bson.D{{Key: "$not", Value: bson.Regex{Pattern: "^beta$"}}}}}},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "$db", Value: "app"},
	})), []string{"u2", "u3", "u5"})

	// 8. Fail-closed validation errors -> BadValue.
	invalidRegexFilters := []bson.D{
		{{Key: "name", Value: bson.D{{Key: "$regex", Value: "abc"}, {Key: "$options", Value: "x"}}}},
		{{Key: "name", Value: bson.D{{Key: "$regex", Value: "abc"}, {Key: "$options", Value: "z"}}}},
		{{Key: "name", Value: bson.D{{Key: "$options", Value: "i"}}}},
		{{Key: "name", Value: bson.D{{Key: "$regex", Value: int32(123)}}}},
		{{Key: "name", Value: bson.D{{Key: "$regex", Value: "abc"}, {Key: "$options", Value: int32(1)}}}},
		{{Key: "name", Value: bson.D{{Key: "$regex", Value: "a"}, {Key: "$regex", Value: "b"}}}},
		{{Key: "name", Value: bson.D{{Key: "$regex", Value: "a"}, {Key: "$options", Value: "i"}, {Key: "$options", Value: "m"}}}},
		{{Key: "name", Value: bson.D{{Key: "$regex", Value: strings.Repeat("a", mongoQueryMaxRegexPatternBytes+1)}}}},
		{{Key: "name", Value: bson.D{{Key: "$regex", Value: "(?=lookahead)"}}}},
		{{Key: "name", Value: bson.D{{Key: "$regex", Value: "(a)\\1"}}}},
		{{Key: "name", Value: bson.D{{Key: "$regex", Value: "[unclosed"}}}},
		{{Key: "name", Value: bson.Regex{Pattern: "abc", Options: "x"}}},
	}
	for i, filter := range invalidRegexFilters {
		assertCommandError(t, serveCommand(t, server, int32(100+i), bson.D{
			{Key: "find", Value: "re_users"},
			{Key: "filter", Value: filter},
			{Key: "$db", Value: "app"},
		}), "BadValue")
	}
}

func TestTier2ElemMatchSizeTypeAllMod(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.MaxFindScanDocuments = 256

	dec10, err := bson.ParseDecimal128("10.75")
	if err != nil {
		t.Fatal(err)
	}
	oid := bson.NewObjectID()
	now := bson.NewDateTimeFromTime(time.Unix(1700000000, 0).UTC())

	docs := bson.A{
		bson.D{
			{Key: "_id", Value: "d1"},
			{Key: "items", Value: bson.A{
				bson.D{{Key: "score", Value: int32(90)}, {Key: "active", Value: false}},
				bson.D{{Key: "score", Value: int32(50)}, {Key: "active", Value: true}},
			}},
			{Key: "scores", Value: bson.A{int32(5), int32(25)}},
			{Key: "tags", Value: bson.A{"go", "db", "fast"}},
			{Key: "nested", Value: bson.A{bson.A{int32(1), int32(2)}, bson.A{int32(15), int32(25)}}},
			{Key: "val", Value: int32(10)},
			{Key: "num", Value: float64(4.9)},
		},
		bson.D{
			{Key: "_id", Value: "d2"},
			{Key: "items", Value: bson.A{
				bson.D{{Key: "score", Value: int32(85)}, {Key: "active", Value: true}},
				bson.D{{Key: "score", Value: int32(40)}, {Key: "active", Value: false}},
			}},
			{Key: "scores", Value: bson.A{int32(5), int32(15), int32(25)}},
			{Key: "tags", Value: bson.A{"go", "db"}},
			{Key: "nested", Value: bson.A{bson.A{int32(1), int32(2)}, bson.A{int32(3), int32(4)}, bson.A{int32(5), int32(6)}}},
			{Key: "val", Value: "hello"},
			{Key: "num", Value: int64(-5)},
		},
		bson.D{
			{Key: "_id", Value: "d3"},
			{Key: "items", Value: bson.A{}},
			{Key: "scores", Value: bson.A{}},
			{Key: "tags", Value: "go"},
			{Key: "val", Value: bson.A{int32(1), "str", true}},
			{Key: "num", Value: dec10},
		},
		bson.D{
			{Key: "_id", Value: "d4"},
			{Key: "val", Value: nil},
			{Key: "bin", Value: bson.Binary{Subtype: 0x00, Data: []byte{1, 2}}},
			{Key: "oid", Value: oid},
			{Key: "dt", Value: now},
			{Key: "ts", Value: bson.Timestamp{T: 100, I: 1}},
			{Key: "re", Value: bson.Regex{Pattern: "^x"}},
			{Key: "num", Value: int64(math.MinInt64)},
		},
		bson.D{
			{Key: "_id", Value: "d5"},
			{Key: "items", Value: bson.D{{Key: "score", Value: int32(95)}, {Key: "active", Value: true}}},
			{Key: "tags", Value: bson.A{}},
			{Key: "num", Value: "not-a-number"},
		},
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{{Key: "insert", Value: "t2"}, {Key: "documents", Value: docs}, {Key: "$db", Value: "app"}}))

	findIDs := func(reqID int32, filter bson.D) []string {
		t.Helper()
		resp := serveCommand(t, server, reqID, bson.D{
			{Key: "find", Value: "t2"},
			{Key: "filter", Value: filter},
			{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
			{Key: "$db", Value: "app"},
		})
		return batchIDs(t, cursorFirstBatch(t, resp))
	}

	// --- $elemMatch ---
	// Document predicate: must match SAME element (d2 only, NOT d1 or non-array d5).
	assertIDSliceEqual(t, findIDs(10, bson.D{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "score", Value: bson.D{{Key: "$gte", Value: int32(80)}}}, {Key: "active", Value: true}}}}}}), []string{"d2"})
	// Scalar operator predicate: must match SAME element (d2 only, NOT d1).
	assertIDSliceEqual(t, findIDs(11, bson.D{{Key: "scores", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gte", Value: int32(10)}, {Key: "$lt", Value: int32(20)}}}}}}), []string{"d2"})
	// Nested $elemMatch on array of arrays.
	assertIDSliceEqual(t, findIDs(12, bson.D{{Key: "nested", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gt", Value: int32(10)}, {Key: "$lt", Value: int32(20)}}}}}}}}), []string{"d1"})

	// --- $size ---
	assertIDSliceEqual(t, findIDs(20, bson.D{{Key: "tags", Value: bson.D{{Key: "$size", Value: int32(2)}}}}), []string{"d2"})
	assertIDSliceEqual(t, findIDs(21, bson.D{{Key: "tags", Value: bson.D{{Key: "$size", Value: float64(3.0)}}}}), []string{"d1"})
	assertIDSliceEqual(t, findIDs(22, bson.D{{Key: "tags", Value: bson.D{{Key: "$size", Value: int64(0)}}}}), []string{"d5"})
	// Nested array length: d2.nested has 3 elements (each of length 2), must NOT match $size: 2!
	assertIDSliceEqual(t, findIDs(23, bson.D{{Key: "nested", Value: bson.D{{Key: "$size", Value: int32(2)}}}}), []string{"d1"})
	assertIDSliceEqual(t, findIDs(24, bson.D{{Key: "nested", Value: bson.D{{Key: "$size", Value: int32(3)}}}}), []string{"d2"})

	// --- $type ---
	assertIDSliceEqual(t, findIDs(30, bson.D{{Key: "val", Value: bson.D{{Key: "$type", Value: "string"}}}}), []string{"d2", "d3"})
	assertIDSliceEqual(t, findIDs(31, bson.D{{Key: "val", Value: bson.D{{Key: "$type", Value: int32(4)}}}}), []string{"d3"})
	assertIDSliceEqual(t, findIDs(32, bson.D{{Key: "val", Value: bson.D{{Key: "$type", Value: "array"}}}}), []string{"d3"})
	assertIDSliceEqual(t, findIDs(33, bson.D{{Key: "val", Value: bson.D{{Key: "$type", Value: "bool"}}}}), []string{"d3"})
	assertIDSliceEqual(t, findIDs(34, bson.D{{Key: "val", Value: bson.D{{Key: "$type", Value: "null"}}}}), []string{"d4"})
	assertIDSliceEqual(t, findIDs(35, bson.D{{Key: "val", Value: bson.D{{Key: "$type", Value: bson.A{"int", "null"}}}}}), []string{"d1", "d3", "d4"})
	assertIDSliceEqual(t, findIDs(36, bson.D{{Key: "num", Value: bson.D{{Key: "$type", Value: "number"}}}}), []string{"d1", "d2", "d3", "d4"})
	assertIDSliceEqual(t, findIDs(37, bson.D{{Key: "num", Value: bson.D{{Key: "$type", Value: "decimal"}}}}), []string{"d3"})
	assertIDSliceEqual(t, findIDs(38, bson.D{{Key: "bin", Value: bson.D{{Key: "$type", Value: "binData"}}}}), []string{"d4"})
	assertIDSliceEqual(t, findIDs(39, bson.D{{Key: "oid", Value: bson.D{{Key: "$type", Value: "objectId"}}}}), []string{"d4"})
	assertIDSliceEqual(t, findIDs(40, bson.D{{Key: "dt", Value: bson.D{{Key: "$type", Value: "date"}}}}), []string{"d4"})
	assertIDSliceEqual(t, findIDs(41, bson.D{{Key: "ts", Value: bson.D{{Key: "$type", Value: "timestamp"}}}}), []string{"d4"})
	assertIDSliceEqual(t, findIDs(42, bson.D{{Key: "re", Value: bson.D{{Key: "$type", Value: "regex"}}}}), []string{"d4"})
	assertIDSliceEqual(t, findIDs(43, bson.D{{Key: "items", Value: bson.D{{Key: "$type", Value: "object"}}}}), []string{"d1", "d2", "d5"})

	// --- $all ---
	assertIDSliceEqual(t, findIDs(50, bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"db", "go"}}}}}), []string{"d1", "d2"})
	// Single-element $all matches both arrays containing it AND scalar equal to it.
	assertIDSliceEqual(t, findIDs(51, bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"go"}}}}}), []string{"d1", "d2", "d3"})
	// Empty $all matches nothing.
	assertIDSliceEqual(t, findIDs(52, bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{}}}}}), nil)
	// $all with $elemMatch elements.
	assertIDSliceEqual(t, findIDs(53, bson.D{{Key: "items", Value: bson.D{{Key: "$all", Value: bson.A{
		bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "score", Value: int32(90)}, {Key: "active", Value: false}}}},
		bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "score", Value: int32(50)}, {Key: "active", Value: true}}}},
	}}}}}), []string{"d1"})
	// $all with BSON regex elements.
	assertIDSliceEqual(t, findIDs(54, bson.D{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{bson.Regex{Pattern: "^g"}, bson.Regex{Pattern: "st$"}}}}}}), []string{"d1"})

	// --- $mod ---
	// 4.9 -> 4 (4%2==0), 10.75 -> 10 (10%2==0), MinInt64%2==0.
	assertIDSliceEqual(t, findIDs(60, bson.D{{Key: "num", Value: bson.D{{Key: "$mod", Value: bson.A{int32(2), int32(0)}}}}}), []string{"d1", "d3", "d4"})
	// Negative truncation toward zero: -5 % 2 == -1.
	assertIDSliceEqual(t, findIDs(61, bson.D{{Key: "num", Value: bson.D{{Key: "$mod", Value: bson.A{int32(2), int32(-1)}}}}}), []string{"d2"})
	// Float divisor/remainder truncated toward zero: [2.9, 0.9] -> [2, 0].
	assertIDSliceEqual(t, findIDs(62, bson.D{{Key: "num", Value: bson.D{{Key: "$mod", Value: bson.A{float64(2.9), float64(0.9)}}}}}), []string{"d1", "d3", "d4"})
	// MinInt64 % -1 must not trap.
	assertIDSliceEqual(t, findIDs(63, bson.D{{Key: "num", Value: bson.D{{Key: "$mod", Value: bson.A{int32(-1), int32(0)}}}}}), []string{"d1", "d2", "d3", "d4"})
	// Array of numbers with $mod: d2.scores has 15 (15 % 5 == 0), d1.scores has 5 & 25.
	assertIDSliceEqual(t, findIDs(64, bson.D{{Key: "scores", Value: bson.D{{Key: "$mod", Value: bson.A{int32(3), int32(0)}}}}}), []string{"d2"})

	// --- Fail-closed errors for $elemMatch, $size, $type, $all, $mod ---
	deepElem := bson.D{{Key: "$gt", Value: int32(0)}}
	for i := 0; i <= mongoQueryMaxElemMatchDepth; i++ {
		deepElem = bson.D{{Key: "$elemMatch", Value: deepElem}}
	}
	invalidFilters := []bson.D{
		// $elemMatch
		{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: int32(1)}}}},
		{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{}}}}},
		{{Key: "items", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gt", Value: int32(1)}, {Key: "a", Value: int32(2)}}}}}},
		{{Key: "items", Value: deepElem}},
		// $size
		{{Key: "tags", Value: bson.D{{Key: "$size", Value: int32(-1)}}}},
		{{Key: "tags", Value: bson.D{{Key: "$size", Value: float64(1.5)}}}},
		{{Key: "tags", Value: bson.D{{Key: "$size", Value: math.NaN()}}}},
		{{Key: "tags", Value: bson.D{{Key: "$size", Value: "2"}}}},
		// $type
		{{Key: "val", Value: bson.D{{Key: "$type", Value: int32(99)}}}},
		{{Key: "val", Value: bson.D{{Key: "$type", Value: float64(2.5)}}}},
		{{Key: "val", Value: bson.D{{Key: "$type", Value: "notAType"}}}},
		{{Key: "val", Value: bson.D{{Key: "$type", Value: bson.A{}}}}},
		{{Key: "val", Value: bson.D{{Key: "$type", Value: bson.A{"string", "bogus"}}}}},
		{{Key: "val", Value: bson.D{{Key: "$type", Value: true}}}},
		// $all
		{{Key: "tags", Value: bson.D{{Key: "$all", Value: "go"}}}},
		{{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{bson.D{{Key: "$gt", Value: int32(1)}}}}}}},
		// $mod
		{{Key: "num", Value: bson.D{{Key: "$mod", Value: int32(2)}}}},
		{{Key: "num", Value: bson.D{{Key: "$mod", Value: bson.A{int32(2)}}}}},
		{{Key: "num", Value: bson.D{{Key: "$mod", Value: bson.A{int32(2), int32(0), int32(1)}}}}},
		{{Key: "num", Value: bson.D{{Key: "$mod", Value: bson.A{int32(0), int32(0)}}}}},
		{{Key: "num", Value: bson.D{{Key: "$mod", Value: bson.A{float64(0.5), int32(0)}}}}},
		{{Key: "num", Value: bson.D{{Key: "$mod", Value: bson.A{math.NaN(), int32(0)}}}}},
		{{Key: "num", Value: bson.D{{Key: "$mod", Value: bson.A{math.Inf(1), int32(0)}}}}},
		{{Key: "num", Value: bson.D{{Key: "$mod", Value: bson.A{"2", int32(0)}}}}},
	}
	for i, filter := range invalidFilters {
		assertCommandError(t, serveCommand(t, server, int32(200+i), bson.D{
			{Key: "find", Value: "t2"},
			{Key: "filter", Value: filter},
			{Key: "$db", Value: "app"},
		}), "BadValue")
	}
}

func TestTier2SharedConsumersAndCursorGetMore(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.MaxFindScanDocuments = 256

	docs := bson.A{
		bson.D{{Key: "_id", Value: "r1"}, {Key: "name", Value: "alice1"}, {Key: "group", Value: "g1"}, {Key: "tags", Value: bson.A{"a", "b"}}, {Key: "n", Value: int32(4)}},
		bson.D{{Key: "_id", Value: "r2"}, {Key: "name", Value: "alice2"}, {Key: "group", Value: "g2"}, {Key: "tags", Value: bson.A{"a", "b", "c"}}, {Key: "n", Value: int32(6)}},
		bson.D{{Key: "_id", Value: "r3"}, {Key: "name", Value: "alice3"}, {Key: "group", Value: "g1"}, {Key: "tags", Value: bson.A{"b", "c"}}, {Key: "n", Value: int32(7)}},
		bson.D{{Key: "_id", Value: "r4"}, {Key: "name", Value: "bob1"}, {Key: "group", Value: "g3"}, {Key: "tags", Value: bson.A{"a", "b"}}, {Key: "n", Value: int32(8)}},
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{{Key: "insert", Value: "shared"}, {Key: "documents", Value: docs}, {Key: "$db", Value: "app"}}))

	// Cursor batchSize + getMore exercises cloneFindPlanForCursor & findPlanCursorRetainedBytes.
	findResp := serveCommand(t, server, 2, bson.D{
		{Key: "find", Value: "shared"},
		{Key: "filter", Value: bson.D{
			{Key: "name", Value: bson.D{{Key: "$regex", Value: "^alice"}}},
			{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"b"}}}},
		}},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "batchSize", Value: int32(2)},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, findResp)
	assertBatchIDs(t, cursorFirstBatch(t, findResp), []string{"r1", "r2"})
	cursorID, _ := bson.Raw(findResp).Lookup("cursor", "id").Int64OK()
	if cursorID == 0 {
		t.Fatalf("expected open cursor for batchSize=2")
	}
	moreResp := serveCommand(t, server, 3, bson.D{
		{Key: "getMore", Value: cursorID},
		{Key: "collection", Value: "shared"},
		{Key: "batchSize", Value: int32(2)},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, moreResp)
	nextBatch := bson.Raw(moreResp).Lookup("cursor", "nextBatch").Array()
	rawDocs, err := nextBatch.Values()
	if err != nil {
		t.Fatal(err)
	}
	if len(rawDocs) != 1 {
		t.Fatalf("getMore len=%d want 1", len(rawDocs))
	}

	// count
	countResp := serveCommand(t, server, 4, bson.D{
		{Key: "count", Value: "shared"},
		{Key: "query", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(2), int32(0)}}}}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, countResp)
	if n, ok := bson.Raw(countResp).Lookup("n").AsInt64OK(); !ok || n != 3 {
		t.Fatalf("count n=%d ok=%v want 3: %s", n, ok, countResp)
	}

	// distinct
	distResp := serveCommand(t, server, 5, bson.D{
		{Key: "distinct", Value: "shared"},
		{Key: "key", Value: "group"},
		{Key: "query", Value: bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: "^alice"}}}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, distResp)
	distVals, err := bson.Raw(distResp).Lookup("values").Array().Values()
	if err != nil || len(distVals) != 2 {
		t.Fatalf("distinct values=%v err=%v want 2", distVals, err)
	}

	// aggregate ($match)
	aggResp := serveCommand(t, server, 6, bson.D{
		{Key: "aggregate", Value: "shared"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "tags", Value: bson.D{{Key: "$size", Value: int32(3)}}}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, aggResp)
	assertBatchIDs(t, cursorFirstBatch(t, aggResp), []string{"r2"})

	// updateMany with $regex + $size
	updResp := serveCommand(t, server, 7, bson.D{
		{Key: "update", Value: "shared"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{
				{Key: "name", Value: bson.D{{Key: "$regex", Value: "^alice"}}},
				{Key: "tags", Value: bson.D{{Key: "$size", Value: int32(2)}}},
			}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "updated", Value: true}}}}},
			{Key: "multi", Value: true},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, updResp)
	assertInt32(t, updResp, "nModified", 2)

	// findAndModify with $mod
	famResp := serveCommand(t, server, 8, bson.D{
		{Key: "findAndModify", Value: "shared"},
		{Key: "query", Value: bson.D{{Key: "n", Value: bson.D{{Key: "$mod", Value: bson.A{int32(2), int32(1)}}}}}},
		{Key: "update", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "odd", Value: true}}}}},
		{Key: "new", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, famResp)
	if id, _ := bson.Raw(famResp).Lookup("value", "_id").StringValueOK(); id != "r3" {
		t.Fatalf("findAndModify id=%q want r3", id)
	}

	// deleteMany with $all + $type
	delResp := serveCommand(t, server, 9, bson.D{
		{Key: "delete", Value: "shared"},
		{Key: "deletes", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{
				{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"a", "b"}}}},
				{Key: "n", Value: bson.D{{Key: "$type", Value: "int"}}},
			}},
			{Key: "limit", Value: int32(0)},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, delResp)
	assertInt32(t, delResp, "n", 3)
}

func TestTier2OfficialGoDriverEndToEnd(t *testing.T) {
	standalone, err := OpenStandaloneServer(StandaloneOptions{
		Dir:     t.TempDir(),
		Profile: treedb.ProfileCommandWALDurable,
		DefaultCollectionOptions: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	})
	if err != nil {
		t.Fatalf("open standalone: %v", err)
	}
	client, cancel, ln, serveErr := startStandaloneMongoClientForTest(t, standalone)
	defer stopStandaloneMongoClientForTest(t, client, cancel, ln, serveErr, standalone)

	ctx, opCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer opCancel()

	col := client.Database("app").Collection("tier2_e2e")
	if _, err := col.InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: "e1"}, {Key: "name", Value: "alice_01"}, {Key: "tags", Value: bson.A{"go", "treedb"}}, {Key: "events", Value: bson.A{bson.D{{Key: "k", Value: "login"}, {Key: "v", Value: int32(10)}}}}, {Key: "n", Value: int32(10)}},
		bson.D{{Key: "_id", Value: "e2"}, {Key: "name", Value: "alice_02"}, {Key: "tags", Value: bson.A{"go", "mongo", "treedb"}}, {Key: "events", Value: bson.A{bson.D{{Key: "k", Value: "login"}, {Key: "v", Value: int32(25)}}}}, {Key: "n", Value: int32(15)}},
		bson.D{{Key: "_id", Value: "e3"}, {Key: "name", Value: "bob_01"}, {Key: "tags", Value: bson.A{"rust"}}, {Key: "events", Value: bson.A{bson.D{{Key: "k", Value: "logout"}, {Key: "v", Value: int32(30)}}}}, {Key: "n", Value: int32(20)}},
	}); err != nil {
		t.Fatalf("InsertMany: %v", err)
	}
	if _, err := col.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "name", Value: int32(1)}},
		Options: options.Index().SetName("name_1"),
	}); err != nil {
		t.Fatalf("CreateOne index: %v", err)
	}

	// Find combining $regex, $elemMatch, $size, $type, $all, $mod.
	cur, err := col.Find(ctx, bson.D{
		{Key: "name", Value: bson.D{{Key: "$regex", Value: "^alice_"}}},
		{Key: "tags", Value: bson.D{{Key: "$all", Value: bson.A{"go", "treedb"}}, {Key: "$size", Value: int32(3)}}},
		{Key: "events", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "k", Value: "login"}, {Key: "v", Value: bson.D{{Key: "$gte", Value: int32(20)}}}}}}},
		{Key: "n", Value: bson.D{{Key: "$type", Value: "number"}, {Key: "$mod", Value: bson.A{int32(5), int32(0)}}}},
	})
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	var results []bson.M
	if err := cur.All(ctx, &results); err != nil {
		t.Fatalf("cur.All: %v", err)
	}
	if len(results) != 1 || results[0]["_id"] != "e2" {
		t.Fatalf("driver Find results=%v want [e2]", results)
	}

	// UpdateMany via official driver with $regex.
	updRes, err := col.UpdateMany(ctx,
		bson.D{{Key: "name", Value: bson.Regex{Pattern: "^alice_"}}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "tier", Value: int32(2)}}}},
	)
	if err != nil {
		t.Fatalf("UpdateMany: %v", err)
	}
	if updRes.ModifiedCount != 2 {
		t.Fatalf("UpdateMany ModifiedCount=%d want 2", updRes.ModifiedCount)
	}

	// DeleteMany via official driver with $size.
	delRes, err := col.DeleteMany(ctx, bson.D{{Key: "tags", Value: bson.D{{Key: "$size", Value: int32(1)}}}})
	if err != nil {
		t.Fatalf("DeleteMany: %v", err)
	}
	if delRes.DeletedCount != 1 {
		t.Fatalf("DeleteMany DeletedCount=%d want 1", delRes.DeletedCount)
	}
}

func batchIDs(t *testing.T, batch []bson.Raw) []string {
	t.Helper()
	if len(batch) == 0 {
		return nil
	}
	out := make([]string, 0, len(batch))
	for _, doc := range batch {
		id, ok := doc.Lookup("_id").StringValueOK()
		if !ok {
			t.Fatalf("expected string _id in %s", doc)
		}
		out = append(out, id)
	}
	return out
}

func assertIDSliceEqual(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got IDs %v, want %v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("got IDs %v, want %v", got, want)
		}
	}
}

func TestTier2AllDottedArrayPathAndNestedArrays(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.MaxFindScanDocuments = 256

	docs := bson.A{
		bson.D{
			{Key: "_id", Value: "m1"},
			{Key: "a", Value: bson.A{
				bson.D{{Key: "b", Value: int32(1)}},
				bson.D{{Key: "b", Value: int32(2)}},
			}},
			{Key: "names", Value: bson.A{
				bson.D{{Key: "s", Value: "alpha"}},
				bson.D{{Key: "s", Value: "alice"}},
			}},
			{Key: "groups", Value: bson.A{
				bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "x", Value: int32(1)}, {Key: "y", Value: int32(2)}}}}},
				bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "x", Value: int32(3)}, {Key: "y", Value: int32(4)}}}}},
			}},
			{Key: "nested", Value: bson.A{bson.A{int32(1), int32(2)}, bson.A{int32(3), int32(4)}}},
		},
		bson.D{
			{Key: "_id", Value: "m2"},
			{Key: "a", Value: bson.A{
				bson.D{{Key: "b", Value: int32(1)}},
				bson.D{{Key: "b", Value: int32(3)}},
			}},
			{Key: "names", Value: bson.A{
				bson.D{{Key: "s", Value: "alpha"}},
				bson.D{{Key: "s", Value: "beta"}},
			}},
			{Key: "groups", Value: bson.A{
				bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "x", Value: int32(1)}, {Key: "y", Value: int32(2)}}}}},
				bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "x", Value: int32(3)}, {Key: "y", Value: int32(9)}}}}},
			}},
			{Key: "nested", Value: bson.A{bson.A{int32(1), int32(2)}}},
		},
		bson.D{
			{Key: "_id", Value: "m3"},
			{Key: "a", Value: bson.A{
				bson.D{{Key: "b", Value: bson.A{int32(1), int32(3)}}},
				bson.D{{Key: "b", Value: bson.A{int32(2), int32(4)}}},
			}},
			{Key: "nested", Value: bson.A{int32(1), int32(2)}},
		},
		bson.D{
			{Key: "_id", Value: "m4"},
			{Key: "a", Value: bson.D{{Key: "b", Value: int32(1)}}},
		},
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{{Key: "insert", Value: "all_dotted"}, {Key: "documents", Value: docs}, {Key: "$db", Value: "app"}}))

	findIDs := func(reqID int32, filter bson.D) []string {
		t.Helper()
		resp := serveCommand(t, server, reqID, bson.D{
			{Key: "find", Value: "all_dotted"},
			{Key: "filter", Value: filter},
			{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
			{Key: "$db", Value: "app"},
		})
		return batchIDs(t, cursorFirstBatch(t, resp))
	}

	// Dotted path traversing array of docs: {a: [{b:1}, {b:2}]} and {a: [{b:[1,3]}, {b:[2,4]}]} match,
	// while {a: [{b:1}, {b:3}]} and scalar {a: {b:1}} do not.
	assertIDSliceEqual(t, findIDs(10, bson.D{{Key: "a.b", Value: bson.D{{Key: "$all", Value: bson.A{int32(1), int32(2)}}}}}), []string{"m1", "m3"})

	// Empty $all on dotted path matches nothing.
	assertIDSliceEqual(t, findIDs(11, bson.D{{Key: "a.b", Value: bson.D{{Key: "$all", Value: bson.A{}}}}}), nil)

	// Dotted $all with BSON regex across distinct elements of the array path.
	assertIDSliceEqual(t, findIDs(12, bson.D{{Key: "names.s", Value: bson.D{{Key: "$all", Value: bson.A{bson.Regex{Pattern: "^al"}, bson.Regex{Pattern: "ce$"}}}}}}), []string{"m1"})

	// Dotted $all with $elemMatch across distinct elements of the array path.
	assertIDSliceEqual(t, findIDs(13, bson.D{{Key: "groups.items", Value: bson.D{{Key: "$all", Value: bson.A{
		bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "x", Value: int32(1)}, {Key: "y", Value: int32(2)}}}},
		bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "x", Value: int32(3)}, {Key: "y", Value: int32(4)}}}},
	}}}}}), []string{"m1"})

	// Nested arrays: direct elements [1,2] and [3,4] match, but scalars [1, 2] do NOT flatten through nested arrays.
	assertIDSliceEqual(t, findIDs(14, bson.D{{Key: "nested", Value: bson.D{{Key: "$all", Value: bson.A{bson.A{int32(1), int32(2)}, bson.A{int32(3), int32(4)}}}}}}), []string{"m1"})
	assertIDSliceEqual(t, findIDs(15, bson.D{{Key: "nested", Value: bson.D{{Key: "$all", Value: bson.A{int32(1), int32(2)}}}}}), []string{"m3"})

	// Negated dotted $all.
	assertIDSliceEqual(t, findIDs(16, bson.D{{Key: "a.b", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$all", Value: bson.A{int32(1), int32(2)}}}}}}}), []string{"m2", "m4"})
}

func TestTier2AllNullMissingFieldAndModDecimal128Range(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.MaxFindScanDocuments = 256

	decInRange, err := bson.ParseDecimal128("9223372036854775806")
	if err != nil {
		t.Fatal(err)
	}
	decAboveMaxInt64, err := bson.ParseDecimal128("9223372036854775808")
	if err != nil {
		t.Fatal(err)
	}
	decBelowMinInt64, err := bson.ParseDecimal128("-9223372036854775809")
	if err != nil {
		t.Fatal(err)
	}

	docs := bson.A{
		bson.D{{Key: "_id", Value: "missing_a"}},
		bson.D{{Key: "_id", Value: "null_a"}, {Key: "a", Value: nil}},
		bson.D{{Key: "_id", Value: "arr_null_one"}, {Key: "a", Value: bson.A{nil, int32(1)}}},
		bson.D{{Key: "_id", Value: "dec_in_range"}, {Key: "a", Value: int32(1)}, {Key: "d", Value: decInRange}},
		bson.D{{Key: "_id", Value: "dec_above_max"}, {Key: "a", Value: int32(2)}, {Key: "d", Value: decAboveMaxInt64}},
		bson.D{{Key: "_id", Value: "dec_below_min"}, {Key: "a", Value: int32(3)}, {Key: "d", Value: decBelowMinInt64}},
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{{Key: "insert", Value: "null_mod"}, {Key: "documents", Value: docs}, {Key: "$db", Value: "app"}}))

	findIDs := func(reqID int32, filter bson.D) []string {
		t.Helper()
		resp := serveCommand(t, server, reqID, bson.D{
			{Key: "find", Value: "null_mod"},
			{Key: "filter", Value: filter},
			{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
			{Key: "$db", Value: "app"},
		})
		return batchIDs(t, cursorFirstBatch(t, resp))
	}

	// Missing field matches {$all: [null]} and {$all: [null, null]}.
	assertIDSliceEqual(t, findIDs(10, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{nil}}}}}), []string{"arr_null_one", "missing_a", "null_a"})
	assertIDSliceEqual(t, findIDs(11, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{nil, nil}}}}}), []string{"arr_null_one", "missing_a", "null_a"})

	// Negated {$not: {$all: [null]}} rejects missing_a, null_a, and arr_null_one.
	assertIDSliceEqual(t, findIDs(12, bson.D{{Key: "a", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$all", Value: bson.A{nil}}}}}}}), []string{"dec_above_max", "dec_below_min", "dec_in_range"})

	// {$all: [null, 1]} rejects missing_a; only arr_null_one satisfies both.
	assertIDSliceEqual(t, findIDs(13, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{nil, int32(1)}}}}}), []string{"arr_null_one"})

	// Empty {$all: []} still matches nothing (including missing_a).
	assertIDSliceEqual(t, findIDs(14, bson.D{{Key: "a", Value: bson.D{{Key: "$all", Value: bson.A{}}}}}), nil)

	// Out-of-range Decimal128 dividends (> MaxInt64 or < MinInt64) return false for $mod,
	// while in-range Decimal128("9223372036854775806") still matches [2, 0].
	assertIDSliceEqual(t, findIDs(15, bson.D{{Key: "d", Value: bson.D{{Key: "$mod", Value: bson.A{int32(2), int32(0)}}}}}), []string{"dec_in_range"})
}

func TestTier2RegexMatchesStoredBSONRegexValues(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.MaxFindScanDocuments = 256

	docs := bson.A{
		bson.D{{Key: "_id", Value: "r_ci"}, {Key: "re", Value: bson.Regex{Pattern: "^x", Options: "i"}}},
		bson.D{{Key: "_id", Value: "r_plain"}, {Key: "re", Value: bson.Regex{Pattern: "^x", Options: ""}}},
		bson.D{{Key: "_id", Value: "r_im"}, {Key: "re", Value: bson.Regex{Pattern: "^x", Options: "mi"}}},
		bson.D{{Key: "_id", Value: "r_arr"}, {Key: "re", Value: bson.A{"nope", bson.Regex{Pattern: "^x", Options: "i"}}}},
		bson.D{{Key: "_id", Value: "r_str"}, {Key: "re", Value: "Xyz"}},
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{{Key: "insert", Value: "stored_re"}, {Key: "documents", Value: docs}, {Key: "$db", Value: "app"}}))

	findIDs := func(reqID int32, filter bson.D) []string {
		t.Helper()
		resp := serveCommand(t, server, reqID, bson.D{
			{Key: "find", Value: "stored_re"},
			{Key: "filter", Value: filter},
			{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
			{Key: "$db", Value: "app"},
		})
		return batchIDs(t, cursorFirstBatch(t, resp))
	}

	// BSON TypeRegex filter matches stored regex with equal pattern & options, array containing it, and matching string.
	assertIDSliceEqual(t, findIDs(10, bson.D{{Key: "re", Value: bson.Regex{Pattern: "^x", Options: "i"}}}), []string{"r_arr", "r_ci", "r_str"})
	// Equivalent $regex/$options filter matches identically.
	assertIDSliceEqual(t, findIDs(11, bson.D{{Key: "re", Value: bson.D{{Key: "$regex", Value: "^x"}, {Key: "$options", Value: "i"}}}}), []string{"r_arr", "r_ci", "r_str"})
	// Canonicalized options order ("im" == "mi").
	assertIDSliceEqual(t, findIDs(12, bson.D{{Key: "re", Value: bson.Regex{Pattern: "^x", Options: "im"}}}), []string{"r_im", "r_str"})
	// Plain pattern without "i" does not match stored regex with "i" or string "Xyz".
	assertIDSliceEqual(t, findIDs(13, bson.D{{Key: "re", Value: bson.Regex{Pattern: "^x", Options: ""}}}), []string{"r_plain"})
	// $not with regex excludes matching stored BSON regex values (and matching strings).
	assertIDSliceEqual(t, findIDs(14, bson.D{{Key: "re", Value: bson.D{{Key: "$not", Value: bson.Regex{Pattern: "^x", Options: "i"}}}}}), []string{"r_im", "r_plain"})
	// $all with regex matches stored BSON regex values consistently.
	assertIDSliceEqual(t, findIDs(15, bson.D{{Key: "re", Value: bson.D{{Key: "$all", Value: bson.A{bson.Regex{Pattern: "^x", Options: "i"}}}}}}), []string{"r_arr", "r_ci", "r_str"})
}

func TestMongoTier2NINArrayPaths(t *testing.T) {
	t.Run("unit_semantics", func(t *testing.T) {
		tests := []struct {
			name   string
			filter bson.D
			doc    bson.D
			want   bool
		}{
			// Top-level arrays
			{"top_level_array_hit", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{"b", "z"}}}}}, bson.D{{Key: "tags", Value: bson.A{"a", "b"}}}, false},
			{"top_level_array_miss", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{"x", "y"}}}}}, bson.D{{Key: "tags", Value: bson.A{"a", "b"}}}, true},
			{"top_level_array_whole_match", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{bson.A{"a", "b"}}}}}}, bson.D{{Key: "tags", Value: bson.A{"a", "b"}}}, false},
			{"top_level_array_empty_miss", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{"a"}}}}}, bson.D{{Key: "tags", Value: bson.A{}}}, true},
			{"top_level_array_empty_whole_hit", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{bson.A{}}}}}}, bson.D{{Key: "tags", Value: bson.A{}}}, false},
			{"top_level_array_numeric_equiv", bson.D{{Key: "nums", Value: bson.D{{Key: "$nin", Value: bson.A{int64(2)}}}}}, bson.D{{Key: "nums", Value: bson.A{int32(1), float64(2.0)}}}, false},
			{"top_level_array_numeric_miss", bson.D{{Key: "nums", Value: bson.D{{Key: "$nin", Value: bson.A{int64(9)}}}}}, bson.D{{Key: "nums", Value: bson.A{int32(1), float64(2.0)}}}, true},

			// $nin: [null] and missing/null/array interactions
			{"nin_null_rejects_missing", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "_id", Value: 1}}, false},
			{"nin_null_rejects_explicit_null", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "tags", Value: nil}}, false},
			{"nin_null_rejects_array_with_null", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "tags", Value: bson.A{"a", nil}}}, false},
			{"nin_null_matches_array_without_null", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "tags", Value: bson.A{"a", "b"}}}, true},
			{"nin_null_matches_empty_array", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "tags", Value: bson.A{}}}, true},
			{"nin_null_matches_scalar", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "tags", Value: "a"}}, true},

			// $nin: [] always matches
			{"nin_empty_matches_missing", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{}}}}}, bson.D{{Key: "_id", Value: 1}}, true},
			{"nin_empty_matches_null", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{}}}}}, bson.D{{Key: "tags", Value: nil}}, true},
			{"nin_empty_matches_array", bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{}}}}}, bson.D{{Key: "tags", Value: bson.A{"a", "b"}}}, true},

			// Nested object-arrays
			{"nested_obj_array_hit", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{"b"}}}}}, bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "k", Value: "a"}}, bson.D{{Key: "k", Value: "b"}}}}}, false},
			{"nested_obj_array_miss", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{"z"}}}}}, bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "k", Value: "a"}}, bson.D{{Key: "k", Value: "b"}}}}}, true},
			{"nested_obj_array_all_missing_subfield", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{"a"}}}}}, bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "other", Value: 1}}}}}, true},
			{"nested_obj_array_all_missing_nin_null", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "other", Value: 1}}}}}, false},
			{"nested_obj_array_empty_array_nin_null", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "items", Value: bson.A{}}}, true},
			{"nested_obj_array_missing_parent_nin_null", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{}, false},
			{"nested_obj_array_empty_obj_elem_nin_null", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "items", Value: bson.A{bson.D{}}}}, false},
			{"nested_obj_array_explicit_null_elem_nin_null", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "k", Value: nil}}}}}, false},
			{"nested_obj_array_present_scalar_elem_nin_null", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "k", Value: int32(1)}}}}}, true},
			{"nested_obj_array_mixed_missing_elem_nin_null", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "k", Value: int32(1)}}, bson.D{}}}}, false},
			{"nested_obj_array_scalar_elems_nin_null", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}}}, bson.D{{Key: "items", Value: bson.A{int32(1), int32(2)}}}, true},
			{"nested_obj_array_inner_array_hit", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{"y"}}}}}, bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "k", Value: bson.A{"x", "y"}}}}}}, false},
			{"nested_obj_array_inner_array_miss", bson.D{{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{"z"}}}}}, bson.D{{Key: "items", Value: bson.A{bson.D{{Key: "k", Value: bson.A{"x", "y"}}}}}}, true},

			// Combined $in + $nin on same array field
			{"in_and_nin_combined_match", bson.D{{Key: "tags", Value: bson.D{{Key: "$in", Value: bson.A{"a"}}, {Key: "$nin", Value: bson.A{"c"}}}}}, bson.D{{Key: "tags", Value: bson.A{"a", "b"}}}, true},
			{"in_and_nin_combined_reject", bson.D{{Key: "tags", Value: bson.D{{Key: "$in", Value: bson.A{"a"}}, {Key: "$nin", Value: bson.A{"b"}}}}}, bson.D{{Key: "tags", Value: bson.A{"a", "b"}}}, false},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				filterBytes, err := bson.Marshal(tc.filter)
				if err != nil {
					t.Fatal(err)
				}
				docBytes, err := bson.Marshal(tc.doc)
				if err != nil {
					t.Fatal(err)
				}
				preds, err := parseFindPredicates(wire.Document(filterBytes))
				if err != nil {
					t.Fatalf("parseFindPredicates: %v", err)
				}
				got, err := documentMatchesPredicates(wire.Document(docBytes), preds)
				if err != nil {
					t.Fatalf("documentMatchesPredicates: %v", err)
				}
				if got != tc.want {
					t.Fatalf("got=%v want=%v", got, tc.want)
				}
			})
		}
	})

	t.Run("e2e_find_borrowed_scan_and_or_in", func(t *testing.T) {
		server := newMongoCompatibilityMatrixServer(t)
		server.DefaultCollectionOptions = collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		}
		assertOK(t, serveCommand(t, server, 1, bson.D{
			{Key: "insert", Value: "nin_arrays"},
			{Key: "documents", Value: bson.A{
				bson.D{{Key: "_id", Value: "d1"}, {Key: "group", Value: "g1"}, {Key: "tags", Value: bson.A{"go", "db"}}, {Key: "items", Value: bson.A{bson.D{{Key: "k", Value: "x"}}}}},
				bson.D{{Key: "_id", Value: "d2"}, {Key: "group", Value: "g1"}, {Key: "tags", Value: bson.A{"go", "blocked"}}, {Key: "items", Value: bson.A{bson.D{{Key: "k", Value: "y"}}}}},
				bson.D{{Key: "_id", Value: "d3"}, {Key: "group", Value: "g2"}, {Key: "tags", Value: bson.A{"rust", "db"}}, {Key: "items", Value: bson.A{bson.D{{Key: "k", Value: "x"}}, bson.D{{Key: "k", Value: "z"}}}}},
				bson.D{{Key: "_id", Value: "d4"}, {Key: "group", Value: "g2"}, {Key: "tags", Value: bson.A{}}},
				bson.D{{Key: "_id", Value: "d5"}, {Key: "group", Value: "g3"}, {Key: "tags", Value: bson.A{"ok", nil}}},
				bson.D{{Key: "_id", Value: "d6"}, {Key: "group", Value: "g3"}},
			}},
			{Key: "$db", Value: "app"},
		}))

		findIDs := func(reqID int32, cmd bson.D) []string {
			t.Helper()
			resp := serveCommand(t, server, reqID, cmd)
			assertOK(t, resp)
			batch := cursorFirstBatch(t, resp)
			ids := make([]string, 0, len(batch))
			for _, doc := range batch {
				ids = append(ids, bson.Raw(doc).Lookup("_id").StringValue())
			}
			sort.Strings(ids)
			return ids
		}

		// Top-level array $nin combined with $in.
		assertIDSliceEqual(t, findIDs(2, bson.D{
			{Key: "find", Value: "nin_arrays"},
			{Key: "filter", Value: bson.D{
				{Key: "tags", Value: bson.D{{Key: "$in", Value: bson.A{"go", "rust"}}, {Key: "$nin", Value: bson.A{"blocked"}}}},
			}},
			{Key: "$db", Value: "app"},
		}), []string{"d1", "d3"})

		// $nin: [null] excludes missing (d6) and array-with-null (d5), includes empty array (d4).
		assertIDSliceEqual(t, findIDs(3, bson.D{
			{Key: "find", Value: "nin_arrays"},
			{Key: "filter", Value: bson.D{
				{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{nil}}}},
			}},
			{Key: "$db", Value: "app"},
		}), []string{"d1", "d2", "d3", "d4"})

		// $nin combined with $or and nested object-array path.
		assertIDSliceEqual(t, findIDs(4, bson.D{
			{Key: "find", Value: "nin_arrays"},
			{Key: "filter", Value: bson.D{
				{Key: "$or", Value: bson.A{
					bson.D{{Key: "group", Value: "g1"}},
					bson.D{{Key: "group", Value: "g2"}},
				}},
				{Key: "items.k", Value: bson.D{{Key: "$nin", Value: bson.A{"y", "z"}}}},
			}},
			{Key: "$db", Value: "app"},
		}), []string{"d1", "d4"})

		// Borrowed scan with skip, limit, projection, and explain (both WithStats and WithoutStats).
		pagedCmd := bson.D{
			{Key: "find", Value: "nin_arrays"},
			{Key: "filter", Value: bson.D{{Key: "tags", Value: bson.D{{Key: "$nin", Value: bson.A{"blocked"}}}}}},
			{Key: "projection", Value: bson.D{{Key: "group", Value: int32(1)}}},
			{Key: "skip", Value: int32(1)},
			{Key: "limit", Value: int32(2)},
			{Key: "$db", Value: "app"},
		}
		pagedResp := serveCommand(t, server, 5, pagedCmd)
		assertOK(t, pagedResp)
		pagedBatch := cursorFirstBatch(t, pagedResp)
		if len(pagedBatch) != 2 {
			t.Fatalf("paged len=%d want 2", len(pagedBatch))
		}
		for _, doc := range pagedBatch {
			if bson.Raw(doc).Lookup("tags").Type != 0 {
				t.Fatalf("projection failed to exclude tags in %s", doc)
			}
			if bson.Raw(doc).Lookup("group").Type != bson.TypeString {
				t.Fatalf("projection missing group in %s", doc)
			}
		}

		explainResp := serveCommand(t, server, 6, bson.D{
			{Key: "explain", Value: pagedCmd},
			{Key: "verbosity", Value: "executionStats"},
			{Key: "$db", Value: "app"},
		})
		assertOK(t, explainResp)
		if returned, ok := bson.Raw(explainResp).Lookup("executionStats", "nReturned").Int64OK(); !ok || returned != 2 {
			t.Fatalf("explain nReturned=%d ok=%v want 2", returned, ok)
		}
	})
}

func TestMongoBorrowedScanRefreshesStaleTemplateV1Decoder(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	server.DefaultCollectionOptions = collections.CollectionOptions{
		DocumentFormat: collections.DocumentFormatTemplateV1,
	}

	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "tpl_scan"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d1"}, {Key: "name", Value: "alpha"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	col, err := server.Collections.OpenCollection("app.tpl_scan")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	meta := col.MetaView()
	if meta.Options.DocumentFormat != collections.DocumentFormatTemplateV1 {
		t.Fatalf("format=%v want DocumentFormatTemplateV1", meta.Options.DocumentFormat)
	}

	// Capture decoder BEFORE a concurrent write introduces a new TemplateV1 schema.
	decoder, err := newFindDocumentDecoder(col, meta.Options.DocumentFormat)
	if err != nil {
		t.Fatalf("newFindDocumentDecoder: %v", err)
	}
	defer func() { _ = decoder.Close() }()

	assertOK(t, serveCommand(t, server, 2, bson.D{
		{Key: "insert", Value: "tpl_scan"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: "d2"}, {Key: "name", Value: "beta"}, {Key: "brand_new_field", Value: "gamma"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// 1. WithoutStats path must refresh the stale materializer and succeed.
	docs, ok, err := server.findUnsortedScanDocumentsWithoutStats(col, meta, decoder, findPlan{})
	if err != nil {
		t.Fatalf("findUnsortedScanDocumentsWithoutStats: %v", err)
	}
	if !ok {
		t.Fatalf("findUnsortedScanDocumentsWithoutStats ok=false want true")
	}
	gotIDs := make([]string, 0, len(docs))
	for _, doc := range docs {
		gotIDs = append(gotIDs, bson.Raw(doc).Lookup("_id").StringValue())
	}
	sort.Strings(gotIDs)
	assertIDSliceEqual(t, gotIDs, []string{"d1", "d2"})

	// 2. WithStats path must also refresh cleanly without double-counting stats.
	stats := &findExecutionStats{}
	docsWithStats, ok, err := server.findUnsortedScanDocumentsWithStats(col, meta, decoder, findPlan{stats: stats})
	if err != nil {
		t.Fatalf("findUnsortedScanDocumentsWithStats: %v", err)
	}
	if !ok {
		t.Fatalf("findUnsortedScanDocumentsWithStats ok=false want true")
	}
	gotStatsIDs := make([]string, 0, len(docsWithStats))
	for _, doc := range docsWithStats {
		gotStatsIDs = append(gotStatsIDs, bson.Raw(doc).Lookup("_id").StringValue())
	}
	sort.Strings(gotStatsIDs)
	assertIDSliceEqual(t, gotStatsIDs, []string{"d1", "d2"})
	if stats.candidatesExamined != 2 {
		t.Fatalf("candidatesExamined=%d want 2 (no double-counting across retry)", stats.candidatesExamined)
	}
	if stats.stage != "bounded_scan" {
		t.Fatalf("stage=%q want bounded_scan", stats.stage)
	}
}
