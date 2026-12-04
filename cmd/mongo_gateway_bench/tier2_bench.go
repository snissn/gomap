package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/nativewire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	tier2PhaseRegexAnchored = "tier2_regex_anchored"
	tier2PhaseElemMatch     = "tier2_elem_match"
	tier2PhaseTypeSizeAll   = "tier2_type_size_all"
	tier2PhaseOrNegation    = "tier2_or_negation"

	tier2ScanResultLimit = 128
)

var tier2BaselinePhases = []string{
	tier2PhaseRegexAnchored,
	tier2PhaseElemMatch,
	tier2PhaseTypeSizeAll,
	tier2PhaseOrNegation,
}

var tier2AllPhases = []string{
	tier2PhaseRegexAnchored,
	tier2PhaseElemMatch,
	tier2PhaseTypeSizeAll,
	tier2PhaseOrNegation,
}

func parseTier2Phases(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	allowed := make(map[string]struct{}, len(tier2AllPhases))
	for _, p := range tier2AllPhases {
		allowed[p] = struct{}{}
	}
	seen := make(map[string]struct{}, len(tier2AllPhases))
	out := make([]string, 0, len(tier2BaselinePhases))
	appendUnique := func(name string) {
		if _, ok := seen[name]; ok {
			return
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	for _, part := range strings.Split(trimmed, ",") {
		name := strings.ToLower(strings.TrimSpace(part))
		if name == "" {
			continue
		}
		switch name {
		case "baseline":
			for _, p := range tier2BaselinePhases {
				appendUnique(p)
			}
		case "all":
			for _, p := range tier2AllPhases {
				appendUnique(p)
			}
		default:
			if _, ok := allowed[name]; !ok {
				return nil, fmt.Errorf("unsupported -tier2-phases entry %q", name)
			}
			appendUnique(name)
		}
	}
	return out, nil
}

func countModMatches(n, mod, rem int) int {
	if n <= rem || mod <= 0 || rem < 0 || rem >= mod {
		return 0
	}
	return (n-1-rem)/mod + 1
}

func tier2RegexAnchoredQuery(op, docCount int) (pattern string, wantCount int) {
	if docCount <= 0 {
		return "^user00000000000", 0
	}
	ordinal := benchmarkDocumentOrdinal(op, 61, docCount)
	group := ordinal / 10
	start := group * 10
	end := min(start+10, docCount)
	return fmt.Sprintf("^user%011d", group), end - start
}

func tier2ElemMatchQuery(op, docCount, limit int) (lo, hi string, wantCount int) {
	b := op % 31
	lo = fmt.Sprintf("bucket-%02d", b)
	hi = fmt.Sprintf("bucket-%02d", b+1)
	total := countModMatches(docCount, 32, b) + countModMatches(docCount, 32, b+1)
	if limit > 0 && total > limit {
		total = limit
	}
	return lo, hi, total
}

func tier2TypeSizeAllQuery(op, docCount, limit int) (city, bucket string, rem int64, wantCount int) {
	b := op % 32
	city = benchmarkCities[b%len(benchmarkCities)]
	bucket = fmt.Sprintf("bucket-%02d", b)
	rem = int64(op % 3)
	count := 0
	for j := b; j < docCount; j += 32 {
		if int64(18+(j%67))%3 == rem {
			count++
			if limit > 0 && count >= limit {
				break
			}
		}
	}
	return city, bucket, rem, count
}

func tier2OrNegationQuery(op, docCount, limit int) (ageA, ageB, norRank, ninRank1, ninRank2 int64, wantCount int) {
	ageA = int64(18 + (op % 20))
	ageB = int64(45 + (op % 20))
	norRank = int64(op % 10)
	ninRank1 = int64((op + 1) % 10)
	ninRank2 = int64((op + 2) % 10)
	count := 0
	for j := 0; j < docCount; j++ {
		age := int64(18 + (j % 67))
		active := j%2 == 0
		rank := int64(j % 1000)
		if ((age == ageA && active) || (age == ageB && active)) && rank != norRank && rank != ninRank1 && rank != ninRank2 && age >= 20 {
			count++
			if limit > 0 && count >= limit {
				break
			}
		}
	}
	return ageA, ageB, norRank, ninRank1, ninRank2, count
}

func mongoFindCount(ctx context.Context, coll *mongo.Collection, filter bson.D, limit int) (int, error) {
	var findOpts *options.FindOptionsBuilder
	if limit > 0 {
		findOpts = options.Find().SetLimit(int64(limit))
	}
	var (
		cur *mongo.Cursor
		err error
	)
	if findOpts != nil {
		cur, err = coll.Find(ctx, filter, findOpts)
	} else {
		cur, err = coll.Find(ctx, filter)
	}
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = cur.Close(context.Background())
	}()
	count := 0
	for cur.Next(ctx) {
		if len(cur.Current) == 0 {
			return 0, errors.New("empty document returned from cursor")
		}
		count++
	}
	if err := cur.Err(); err != nil {
		return 0, err
	}
	return count, nil
}

func runTier2BenchmarkPhases(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, coll *mongo.Collection) ([]phaseResult, error) {
	if len(cfg.Tier2Phases) == 0 {
		return nil, nil
	}
	ops := cfg.Tier2Ops
	if ops <= 0 {
		ops = 500
	}
	readCtx, cancel := withoutDeadline(ctx)
	defer cancel()

	results := make([]phaseResult, 0, len(cfg.Tier2Phases))
	for _, phaseName := range cfg.Tier2Phases {
		var (
			phase phaseResult
			err   error
		)
		switch phaseName {
		case tier2PhaseRegexAnchored:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier2PhaseRegexAnchored, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					pattern, want := tier2RegexAnchoredQuery(i, cfg.Documents)
					filter := bson.D{{Key: "email", Value: bson.D{{Key: "$regex", Value: pattern}}}}
					begin := time.Now()
					got, err := mongoFindCount(readCtx, coll, filter, 0)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if got != want {
						return fmt.Errorf("%s op=%d pattern=%q got=%d want=%d", tier2PhaseRegexAnchored, i, pattern, got, want)
					}
				}
				return nil
			})

		case tier2PhaseElemMatch:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier2PhaseElemMatch, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					lo, hi, want := tier2ElemMatchQuery(i, cfg.Documents, tier2ScanResultLimit)
					filter := bson.D{{Key: "tags", Value: bson.D{{Key: "$elemMatch", Value: bson.D{{Key: "$gte", Value: lo}, {Key: "$lte", Value: hi}}}}}}
					begin := time.Now()
					got, err := mongoFindCount(readCtx, coll, filter, tier2ScanResultLimit)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if got != want {
						return fmt.Errorf("%s op=%d range=[%q,%q] got=%d want=%d", tier2PhaseElemMatch, i, lo, hi, got, want)
					}
				}
				return nil
			})

		case tier2PhaseTypeSizeAll:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier2PhaseTypeSizeAll, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					city, bucket, rem, want := tier2TypeSizeAllQuery(i, cfg.Documents, tier2ScanResultLimit)
					filter := bson.D{
						{Key: "tags", Value: bson.D{
							{Key: "$type", Value: "array"},
							{Key: "$size", Value: int32(2)},
							{Key: "$all", Value: bson.A{city, bucket}},
						}},
						{Key: "age", Value: bson.D{
							{Key: "$mod", Value: bson.A{int64(3), rem}},
						}},
					}
					begin := time.Now()
					got, err := mongoFindCount(readCtx, coll, filter, tier2ScanResultLimit)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if got != want {
						return fmt.Errorf("%s op=%d city=%q bucket=%q rem=%d got=%d want=%d", tier2PhaseTypeSizeAll, i, city, bucket, rem, got, want)
					}
				}
				return nil
			})

		case tier2PhaseOrNegation:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier2PhaseOrNegation, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					ageA, ageB, norRank, ninRank1, ninRank2, want := tier2OrNegationQuery(i, cfg.Documents, tier2ScanResultLimit)
					filter := bson.D{
						{Key: "$or", Value: bson.A{
							bson.D{{Key: "age", Value: ageA}, {Key: "active", Value: true}},
							bson.D{{Key: "age", Value: ageB}, {Key: "active", Value: bson.D{{Key: "$ne", Value: false}}}},
						}},
						{Key: "$nor", Value: bson.A{
							bson.D{{Key: "profile.rank", Value: norRank}},
						}},
						{Key: "profile.rank", Value: bson.D{{Key: "$nin", Value: bson.A{ninRank1, ninRank2}}}},
						{Key: "age", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int64(20)}}}}},
						{Key: "nonexistent_tier2_field", Value: bson.D{{Key: "$exists", Value: false}}},
					}
					begin := time.Now()
					got, err := mongoFindCount(readCtx, coll, filter, tier2ScanResultLimit)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if got != want {
						return fmt.Errorf("%s op=%d ageA=%d ageB=%d got=%d want=%d", tier2PhaseOrNegation, i, ageA, ageB, got, want)
					}
				}
				return nil
			})

		default:
			return nil, fmt.Errorf("unknown Tier 2 phase %q", phaseName)
		}
		if err != nil {
			return nil, fmt.Errorf("tier2 phase %s: %w", phaseName, err)
		}
		if phase.Name != "" {
			results = append(results, phase)
		}
	}
	return results, nil
}

func nativeWireScanFilterCount(ctx context.Context, client *nativewire.Client, collName string, filter collections.DocumentFilter, resultLimit int) (int, error) {
	pageLimit := max(resultLimit, tier2ScanResultLimit)
	limits := nativewire.CursorLimits{MaxItems: pageLimit}
	res, err := client.OpenScanFilter(ctx, collName, filter, resultLimit, limits)
	if err != nil {
		return 0, err
	}
	count := len(res.Docs)
	for _, doc := range res.Docs {
		if len(doc) == 0 {
			return 0, errors.New("nativewire OpenScanFilter returned empty document")
		}
	}
	cursorID := res.Cursor.CursorID
	hasMore := res.Cursor.HasMore
	for hasMore && cursorID != 0 {
		next, err := client.CursorNext(ctx, cursorID, limits)
		if err != nil {
			return 0, err
		}
		for _, doc := range next.Docs {
			if len(doc) == 0 {
				return 0, errors.New("nativewire CursorNext returned empty document")
			}
		}
		count += len(next.Docs)
		cursorID = next.Cursor.CursorID
		hasMore = next.Cursor.HasMore
	}
	return count, nil
}

func runTier2NativeWirePhases(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder, client *nativewire.Client, collName string) ([]phaseResult, error) {
	if len(cfg.Tier2Phases) == 0 {
		return nil, nil
	}
	ops := cfg.Tier2Ops
	if ops <= 0 {
		ops = 500
	}
	results := make([]phaseResult, 0, len(cfg.Tier2Phases))

	for _, phaseName := range cfg.Tier2Phases {
		var (
			phase phaseResult
			err   error
		)
		switch phaseName {
		case tier2PhaseRegexAnchored:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier2PhaseRegexAnchored, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					pattern, want := tier2RegexAnchoredQuery(i, cfg.Documents)
					filter := collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{
							{Field: "email", Op: collections.FilterOpRegex, Value: collections.FieldString(pattern)},
						},
					}
					begin := time.Now()
					got, err := nativeWireScanFilterCount(ctx, client, collName, filter, 0)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if got != want {
						return fmt.Errorf("nativewire %s op=%d pattern=%q got=%d want=%d", tier2PhaseRegexAnchored, i, pattern, got, want)
					}
				}
				return nil
			})

		case tier2PhaseElemMatch:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier2PhaseElemMatch, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					lo, hi, want := tier2ElemMatchQuery(i, cfg.Documents, tier2ScanResultLimit)
					filter := collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{
							{
								Field: "tags",
								Op:    collections.FilterOpElemMatch,
								ElemMatch: &collections.DocumentFilter{
									Predicates: []collections.FieldPredicate{
										{Field: "", Op: collections.FilterOpGte, Value: collections.FieldString(lo)},
										{Field: "", Op: collections.FilterOpLte, Value: collections.FieldString(hi)},
									},
								},
							},
						},
					}
					begin := time.Now()
					got, err := nativeWireScanFilterCount(ctx, client, collName, filter, tier2ScanResultLimit)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if got != want {
						return fmt.Errorf("nativewire %s op=%d range=[%q,%q] got=%d want=%d", tier2PhaseElemMatch, i, lo, hi, got, want)
					}
				}
				return nil
			})

		case tier2PhaseTypeSizeAll:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier2PhaseTypeSizeAll, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					city, bucket, rem, want := tier2TypeSizeAllQuery(i, cfg.Documents, tier2ScanResultLimit)
					filter := collections.DocumentFilter{
						Predicates: []collections.FieldPredicate{
							{Field: "tags", Op: collections.FilterOpType, Value: collections.FieldString("array")},
							{Field: "tags", Op: collections.FilterOpSize, Value: collections.FieldInt64(2)},
							{Field: "tags", Op: collections.FilterOpAll, Values: []collections.FieldValue{collections.FieldString(city), collections.FieldString(bucket)}},
							{Field: "age", Op: collections.FilterOpMod, ModDivisor: 3, ModRemainder: rem},
						},
					}
					begin := time.Now()
					got, err := nativeWireScanFilterCount(ctx, client, collName, filter, tier2ScanResultLimit)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if got != want {
						return fmt.Errorf("nativewire %s op=%d city=%q bucket=%q rem=%d got=%d want=%d", tier2PhaseTypeSizeAll, i, city, bucket, rem, got, want)
					}
				}
				return nil
			})

		case tier2PhaseOrNegation:
			phase, err = measureTreeDBProfiledPhaseWithBudget(target, profiler, cfg, tier2PhaseOrNegation, ops, func(sample func(time.Duration), shouldStop func() bool) error {
				for i := 0; i < ops; i++ {
					if i > 0 && shouldStop() {
						break
					}
					ageA, ageB, norRank, ninRank1, ninRank2, want := tier2OrNegationQuery(i, cfg.Documents, tier2ScanResultLimit)
					filter := collections.DocumentFilter{
						Or: []collections.DocumentFilter{
							{
								Predicates: []collections.FieldPredicate{
									{Field: "age", Op: collections.FilterOpEq, Value: collections.FieldInt64(ageA)},
									{Field: "active", Op: collections.FilterOpEq, Value: collections.FieldBool(true)},
								},
							},
							{
								Predicates: []collections.FieldPredicate{
									{Field: "age", Op: collections.FilterOpEq, Value: collections.FieldInt64(ageB)},
									{Field: "active", Op: collections.FilterOpNe, Value: collections.FieldBool(false)},
								},
							},
						},
						Nor: []collections.DocumentFilter{
							{
								Predicates: []collections.FieldPredicate{
									{Field: "profile.rank", Op: collections.FilterOpEq, Value: collections.FieldInt64(norRank)},
								},
							},
						},
						Not: &collections.DocumentFilter{
							Predicates: []collections.FieldPredicate{
								{Field: "age", Op: collections.FilterOpLt, Value: collections.FieldInt64(20)},
							},
						},
						Predicates: []collections.FieldPredicate{
							{Field: "profile.rank", Op: collections.FilterOpNin, Values: []collections.FieldValue{collections.FieldInt64(ninRank1), collections.FieldInt64(ninRank2)}},
							{Field: "nonexistent_tier2_field", Op: collections.FilterOpExists, Value: collections.FieldBool(false)},
						},
					}
					begin := time.Now()
					got, err := nativeWireScanFilterCount(ctx, client, collName, filter, tier2ScanResultLimit)
					sample(time.Since(begin))
					if err != nil {
						return err
					}
					if got != want {
						return fmt.Errorf("nativewire %s op=%d ageA=%d ageB=%d got=%d want=%d", tier2PhaseOrNegation, i, ageA, ageB, got, want)
					}
				}
				return nil
			})

		default:
			return nil, fmt.Errorf("unsupported tier2 phase %q", phaseName)
		}
		if err != nil {
			return nil, fmt.Errorf("tier2 phase %s: %w", phaseName, err)
		}
		if phase.Name != "" {
			results = append(results, phase)
		}
	}
	return results, nil
}

func runTier2DirectPhases(ctx context.Context, cfg config, target *benchTarget, profiler *profileRecorder) ([]phaseResult, error) {
	if target == nil || target.collections == nil {
		return nil, errors.New("direct TreeDB Tier 2 benchmark requires a collection manager")
	}
	srv := nativewire.NewServer(nativewire.ServerOptions{
		Collections:      target.collections,
		Backend:          target.db,
		MaxScanDocuments: max(1, cfg.Documents, cfg.Tier1Ops, cfg.Tier2Ops, 2000),
	})
	defer func() { _ = srv.Close() }()

	directTarget := *target
	directTarget.nativeServer = srv
	directCfg := cfg
	directCfg.ClientMode = clientModeNativeWireInproc

	client, cleanup, err := nativewire.NewInProcessClient(ctx, srv)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cleanup() }()

	collName := directTreeDBCollectionName(cfg)
	return runTier2NativeWirePhases(ctx, directCfg, &directTarget, profiler, client, collName)
}
