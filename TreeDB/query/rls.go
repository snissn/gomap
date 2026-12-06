package query

import (
	"context"

	"github.com/snissn/gomap/TreeDB/collections"
)

// executeWithRLS enforces fail-closed Row-Level Security on an RLS-enabled
// collection by resolving the caller's Principal from ctx and compiling an
// ephemeral tenant-bound plan without mutating cp. Concurrent callers on the
// same *CompiledPlan with different Principals never share or leak tenant
// predicates or results.
func (cp *CompiledPlan) executeWithRLS(ctx context.Context) (*QueryResult, error) {
	p, policy, bypass, err := cp.col.ResolveRLSPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if bypass {
		return cp.executeUnchecked(ctx)
	}

	boundPlan := cp.plan
	var readCheck func(doc []byte) (bool, error)
	if policy.ReadPredicate != nil {
		readCheck = func(doc []byte) (bool, error) {
			return policy.ReadPredicate(ctx, p, doc)
		}
	} else {
		tenantPred := Eq(Field(policy.EffectiveTenantField()), Lit(StringValue(p.TenantID)))
		if boundPlan.Filter == nil {
			boundPlan.Filter = tenantPred
		} else {
			boundPlan.Filter = And(boundPlan.Filter, tenantPred)
		}
	}

	boundCP, err := compileInternal(cp.col, cp.resolver, boundPlan, cp.opts, readCheck)
	if err != nil {
		return nil, err
	}
	return boundCP.executeUnchecked(ctx)
}

func (cp *CompiledPlan) checkRLSRow(doc []byte, docFmt collections.DocumentFormat, mat *collections.StoredDocumentJSONMaterializer) (bool, error) {
	if cp.rlsReadCheck == nil {
		return true, nil
	}
	if docFmt == collections.DocumentFormatTemplateV1 && mat != nil && len(doc) > 0 {
		materialized, err := mat.StoredDocumentJSON(doc)
		if err != nil {
			return false, err
		}
		doc = materialized
	}
	return cp.rlsReadCheck(doc)
}
