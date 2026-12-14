package mongogateway

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	singlePassMaxTopFields    = 16
	singlePassMaxDottedFields = 8
)

type singlePassPredRef struct {
	topSlot    int8 // -1 if fallback
	dottedSlot int8 // -1 if top-level or fallback
}

type singlePassDottedSpec struct {
	topSlot int8
	child   string
}

type singlePassBSONPlanMatcher struct {
	enabled      bool
	numTop       int
	topFields    [singlePassMaxTopFields]string
	allFoundMask uint16
	numDotted    int
	dottedSpecs  [singlePassMaxDottedFields]singlePassDottedSpec
	topPredRefs  []singlePassPredRef
	orPredRefs   [][]singlePassPredRef
	norPredRefs  [][]singlePassPredRef
	plan         findPlan
}

func compileSinglePassBSONPlanMatcher(plan findPlan) singlePassBSONPlanMatcher {
	totalPreds := len(plan.predicates)
	for _, b := range plan.orBranches {
		totalPreds += len(b)
	}
	for _, b := range plan.norBranches {
		totalPreds += len(b)
	}
	// Single-pass extraction only pays off when there are >= 2 predicates
	// (otherwise a single lookupTopLevelRawValue is already optimal).
	if totalPreds < 2 {
		return singlePassBSONPlanMatcher{plan: plan}
	}

	m := singlePassBSONPlanMatcher{
		plan: plan,
	}
	addTop := func(name string) int8 {
		for i := 0; i < m.numTop; i++ {
			if m.topFields[i] == name {
				return int8(i)
			}
		}
		if m.numTop >= singlePassMaxTopFields {
			return -1
		}
		slot := int8(m.numTop)
		m.topFields[m.numTop] = name
		m.numTop++
		return slot
	}
	addDotted := func(parent, child string) (int8, int8) {
		topSlot := addTop(parent)
		if topSlot < 0 {
			return -1, -1
		}
		for i := 0; i < m.numDotted; i++ {
			if m.dottedSpecs[i].topSlot == topSlot && m.dottedSpecs[i].child == child {
				return topSlot, int8(i)
			}
		}
		if m.numDotted >= singlePassMaxDottedFields {
			return -1, -1
		}
		dSlot := int8(m.numDotted)
		m.dottedSpecs[m.numDotted] = singlePassDottedSpec{topSlot: topSlot, child: child}
		m.numDotted++
		return topSlot, dSlot
	}
	compileList := func(preds []findPredicate) []singlePassPredRef {
		if len(preds) == 0 {
			return nil
		}
		refs := make([]singlePassPredRef, len(preds))
		for i := range preds {
			f := preds[i].field
			if f == "" {
				refs[i] = singlePassPredRef{topSlot: -1, dottedSlot: -1}
				continue
			}
			dot := strings.IndexByte(f, '.')
			if dot < 0 {
				refs[i] = singlePassPredRef{topSlot: addTop(f), dottedSlot: -1}
				continue
			}
			parent := f[:dot]
			rest := f[dot+1:]
			if parent == "" || rest == "" || strings.IndexByte(rest, '.') >= 0 {
				refs[i] = singlePassPredRef{topSlot: -1, dottedSlot: -1}
				continue
			}
			tSlot, dSlot := addDotted(parent, rest)
			refs[i] = singlePassPredRef{topSlot: tSlot, dottedSlot: dSlot}
		}
		return refs
	}

	m.topPredRefs = compileList(plan.predicates)
	if len(plan.orBranches) > 0 {
		m.orPredRefs = make([][]singlePassPredRef, len(plan.orBranches))
		for i, b := range plan.orBranches {
			m.orPredRefs[i] = compileList(b)
		}
	}
	if len(plan.norBranches) > 0 {
		m.norPredRefs = make([][]singlePassPredRef, len(plan.norBranches))
		for i, b := range plan.norBranches {
			m.norPredRefs[i] = compileList(b)
		}
	}
	if m.numTop == 0 {
		return singlePassBSONPlanMatcher{plan: plan}
	}
	m.allFoundMask = uint16((uint32(1) << uint(m.numTop)) - 1)
	m.enabled = true
	return m
}

func (m *singlePassBSONPlanMatcher) extractTopFields(raw []byte, vals *[singlePassMaxTopFields]bson.RawValue) (uint16, bool) {
	if len(raw) < 5 {
		return 0, false
	}
	docLen := int(int32(binary.LittleEndian.Uint32(raw[:4])))
	if docLen < 5 || docLen > len(raw) || raw[docLen-1] != 0x00 {
		return 0, false
	}
	rem := raw[4 : docLen-1]
	var foundMask uint16
	allMask := m.allFoundMask
	numTop := m.numTop
	for len(rem) > 0 {
		if len(rem) < 2 {
			return 0, false
		}
		t := bson.Type(rem[0])
		rem = rem[1:]
		nul := bytes.IndexByte(rem, 0)
		if nul < 0 {
			return 0, false
		}
		keyBytes := rem[:nul]
		valRem := rem[nul+1:]
		vlen, ok := rawBSONValueLenFast(t, valRem)
		if !ok {
			return 0, false
		}
		keyLen := len(keyBytes)
		for i := 0; i < numTop; i++ {
			bit := uint16(1) << uint(i)
			if foundMask&bit == 0 && len(m.topFields[i]) == keyLen && string(keyBytes) == m.topFields[i] {
				vals[i] = bson.RawValue{Type: t, Value: valRem[:vlen]}
				foundMask |= bit
				if foundMask == allMask {
					return foundMask, true
				}
				break
			}
		}
		rem = valRem[vlen:]
	}
	return foundMask, true
}

type singlePassEvalState struct {
	vals           [singlePassMaxTopFields]bson.RawValue
	foundMask      uint16
	dottedVals     [singlePassMaxDottedFields]bson.RawValue
	dottedResolved uint8
	dottedFound    uint8
	dottedFallback uint8
}

func (m *singlePassBSONPlanMatcher) evalPredList(
	doc wire.Document,
	preds []findPredicate,
	refs []singlePassPredRef,
	st *singlePassEvalState,
	budget *int,
) (bool, error) {
	for i := range preds {
		pred := &preds[i]
		ref := refs[i]
		if ref.topSlot < 0 {
			matched, err := documentMatchesDottedPredicateWithBudget(doc, *pred, budget)
			if err != nil || !matched {
				return matched, err
			}
			continue
		}
		if ref.dottedSlot < 0 {
			bit := uint16(1) << uint(ref.topSlot)
			if st.foundMask&bit == 0 {
				if missingValueMatchesPredicate(*pred) != pred.negate {
					continue
				}
				return false, nil
			}
			val := st.vals[ref.topSlot]
			if val.Type == bson.TypeArray && predicateRejectsArrayTraversal(*pred) {
				return false, fmt.Errorf("Mongo gateway %s predicate does not support array path %q", findPredicateName(*pred), pred.field)
			}
			matched, err := topLevelValueMatchesPredicateWithBudget(val, *pred, budget)
			if err != nil {
				return false, err
			}
			if matched == pred.negate {
				return false, nil
			}
			continue
		}
		dBit := uint8(1) << uint(ref.dottedSlot)
		if st.dottedResolved&dBit == 0 {
			st.dottedResolved |= dBit
			spec := m.dottedSpecs[ref.dottedSlot]
			pBit := uint16(1) << uint(spec.topSlot)
			if st.foundMask&pBit != 0 {
				parentVal := st.vals[spec.topSlot]
				if parentVal.Type == bson.TypeEmbeddedDocument {
					if subVal, ok := lookupTopLevelRawValue(bson.Raw(parentVal.Value), spec.child); ok {
						if subVal.Type == bson.TypeArray {
							st.dottedFallback |= dBit
						} else {
							st.dottedVals[ref.dottedSlot] = subVal
							st.dottedFound |= dBit
						}
					}
				} else {
					st.dottedFallback |= dBit
				}
			}
		}
		if st.dottedFallback&dBit != 0 {
			matched, err := documentMatchesDottedPredicateWithBudget(doc, *pred, budget)
			if err != nil || !matched {
				return matched, err
			}
			continue
		}
		if st.dottedFound&dBit == 0 {
			if missingValueMatchesPredicate(*pred) != pred.negate {
				continue
			}
			return false, nil
		}
		matched, err := valueMatchesPredicateWithBudget(st.dottedVals[ref.dottedSlot], *pred, budget)
		if err != nil {
			return false, err
		}
		if matched == pred.negate {
			return false, nil
		}
	}
	return true, nil
}

func (m *singlePassBSONPlanMatcher) matchWithBudget(doc wire.Document, budget *int) (bool, error) {
	if !m.enabled {
		return documentMatchesPlanWithBudget(doc, m.plan, budget)
	}
	var st singlePassEvalState
	var ok bool
	st.foundMask, ok = m.extractTopFields(doc, &st.vals)
	if !ok {
		return documentMatchesPlanWithBudget(doc, m.plan, budget)
	}
	if len(m.plan.predicates) > 0 {
		matched, err := m.evalPredList(doc, m.plan.predicates, m.topPredRefs, &st, budget)
		if err != nil || !matched {
			return matched, err
		}
	}
	if len(m.plan.orBranches) > 0 {
		orMatched := false
		for i, branch := range m.plan.orBranches {
			branchMatch, err := m.evalPredList(doc, branch, m.orPredRefs[i], &st, budget)
			if err != nil {
				return false, err
			}
			if branchMatch {
				orMatched = true
				break
			}
		}
		if !orMatched {
			return false, nil
		}
	}
	for i, branch := range m.plan.norBranches {
		norMatch, err := m.evalPredList(doc, branch, m.norPredRefs[i], &st, budget)
		if err != nil {
			return false, err
		}
		if norMatch {
			return false, nil
		}
	}
	return true, nil
}
