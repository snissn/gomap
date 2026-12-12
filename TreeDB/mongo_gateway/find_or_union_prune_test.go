package mongogateway

import (
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestPlanOrUnionPrunesContradictedNegatedBranches(t *testing.T) {
	meta := collections.CollectionMeta{
		Name: "or_neg_gw",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
		Indexes: []collections.IndexDefinition{
			{Name: "age_1", Field: "age", ValueType: collections.IndexValueBSONOrderedV2},
		},
	}

	rawDoc, err := bson.Marshal(bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "age", Value: int64(18)}, {Key: "active", Value: true}},
			bson.D{{Key: "age", Value: int64(45)}, {Key: "active", Value: bson.D{{Key: "$ne", Value: false}}}},
		}},
		{Key: "$nor", Value: bson.A{
			bson.D{{Key: "profile.rank", Value: int64(0)}},
		}},
		{Key: "profile.rank", Value: bson.D{{Key: "$nin", Value: bson.A{int64(1), int64(2)}}}},
		{Key: "age", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$lt", Value: int64(20)}}}}},
		{Key: "nonexistent_tier2_field", Value: bson.D{{Key: "$exists", Value: false}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	preds, orBranches, norBranches, err := parseFindFilter(rawDoc)
	if err != nil {
		t.Fatalf("parseFindFilter: %v", err)
	}
	plan := finalizeFindPlan(findPlan{
		predicates:  preds,
		orBranches:  orBranches,
		norBranches: norBranches,
		limit:       128,
	})
	orPlan, ok, err := planOrUnion(meta, plan)
	if err != nil || !ok {
		t.Fatalf("planOrUnion ok=%v err=%v", ok, err)
	}
	if orPlan.allEmpty {
		t.Fatalf("expected non-empty plan (branch 1 age==45 must survive)")
	}
	if len(orPlan.branches) != 2 {
		t.Fatalf("branches=%d want 2", len(orPlan.branches))
	}
	if orPlan.branches[0].kind != orUnionBranchEmpty {
		t.Fatalf("branch 0 (age==18 with $not:{$lt:20}) kind=%v want empty", orPlan.branches[0].kind)
	}
	if orPlan.branches[1].kind != orUnionBranchIndexEq {
		t.Fatalf("branch 1 (age==45) kind=%v want IndexEq", orPlan.branches[1].kind)
	}

	// Verify $nor contradiction also prunes branch 0 when age==45 is excluded by $nor.
	rawNor, err := bson.Marshal(bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "age", Value: int64(45)}},
			bson.D{{Key: "age", Value: int64(50)}},
		}},
		{Key: "$nor", Value: bson.A{
			bson.D{{Key: "age", Value: int64(45)}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	p2, ob2, nb2, err := parseFindFilter(rawNor)
	if err != nil {
		t.Fatal(err)
	}
	orPlan2, ok, err := planOrUnion(meta, finalizeFindPlan(findPlan{predicates: p2, orBranches: ob2, norBranches: nb2}))
	if err != nil || !ok || orPlan2.branches[0].kind != orUnionBranchEmpty || orPlan2.branches[1].kind != orUnionBranchIndexEq {
		t.Fatalf("$nor pruning unexpected: ok=%v err=%v plan=%+v", ok, err, orPlan2)
	}
}
