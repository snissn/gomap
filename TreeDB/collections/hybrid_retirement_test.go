package collections

import (
	"errors"
	"testing"
)

func TestOrdinaryFilteredVectorHybridFailsBeforeReadOwner(t *testing.T) {
	for _, withText := range []bool{false, true} {
		t.Run(map[bool]string{false: "vector", true: "text_and_vector"}[withText], func(t *testing.T) {
			opts := HybridSearchOptions{
				TopK:         1,
				Vector:       &HybridVectorQuery{IndexName: "embedding", Query: []float32{1, 0}},
				ScalarFilter: &HybridScalarFilter{IndexName: "category", Value: "a"},
			}
			if withText {
				opts.Text = &HybridTextQuery{IndexName: "body", Query: "hello"}
			}
			// Ordinary filtered vector hybrid is supported in Wave B3, so an empty
			// collection (nil DB / no read owner) must still fail closed cleanly
			// with snapshot_mismatch and zero results rather than panicking.
			response, err := (&Collection{}).searchHybridWithCandidateBudgetPolicy(opts, hybridCandidateBudgetPolicyDefault)
			if err == nil || response.Stats.FailClosed != 1 || response.Stats.FailClosedReason != HybridFailClosedReasonSnapshotMismatch {
				t.Fatalf("got response %+v, error %v; want snapshot_mismatch fail-closed", response, err)
			}
			if len(response.Results) != 0 || len(response.Candidates) != 0 {
				t.Fatalf("failed query returned results: %+v", response)
			}
		})
	}
}

func TestOrdinaryFilteredQuantizedHybridFailsBeforeReadOwner(t *testing.T) {
	opts := HybridSearchOptions{
		TopK:         1,
		Vector:       &HybridVectorQuery{IndexName: "embedding", Query: []float32{1, 0}, QueryMode: VectorIndexQueryModeQuantizedRerank, QuantizedIndexName: "q", QuantizedRerankCandidates: 4},
		ScalarFilter: &HybridScalarFilter{IndexName: "category", Value: "a"},
	}
	response, err := (&Collection{}).searchHybridWithCandidateBudgetPolicy(opts, hybridCandidateBudgetPolicyDefault)
	if !errors.Is(err, ErrHybridSearchUnsupported) || response.Stats.FailClosedReason != HybridFailClosedReasonUnsupported || len(response.Results) != 0 {
		t.Fatalf("got response %+v, error %v; want unsupported before read", response, err)
	}
}

// The retired filtered-vector route must fail before executing either source or
// reading scalar postings, even when the collection has otherwise valid indexes.
func requireFilteredVectorHybridUnsupported5275(t *testing.T, response HybridSearchResponse, err error) {
	t.Helper()
	if !errors.Is(err, ErrHybridSearchUnsupported) || response.Stats.FailClosed != 1 || response.Stats.FailClosedReason != HybridFailClosedReasonUnsupported {
		t.Fatalf("response=%+v err=%v want fail-closed unsupported", response, err)
	}
	if len(response.Results) != 0 || len(response.Candidates) != 0 || response.Snapshot != (HybridSearchSnapshot{}) || response.Stats.DocumentsFetched != 0 || response.Stats.FullDocumentScanFallbacks != 0 || response.Stats.TextPostingsScanned != 0 || response.Stats.VectorCandidatesExamined != 0 || response.Stats.ScalarFilterLookups != 0 {
		t.Fatalf("unsupported filtered-vector query executed work: %+v", response)
	}
}
