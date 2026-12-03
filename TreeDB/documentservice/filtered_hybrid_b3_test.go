package documentservice

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestOrdinaryFilteredAnnRetriesAndFailsClosedOnConcurrentScalarMutation(t *testing.T) {
	ctx := context.Background()
	svc, backend := newTestService(t)
	t.Cleanup(func() {
		_ = svc.Close()
		_ = backend.Close()
	})

	info, err := svc.CreateIndex(ctx, CreateIndexRequest{
		Name:      "race_docs",
		Dimension: 2,
		ScalarFields: []ScalarFieldDeclaration{
			{Field: "meta.tenant", ValueType: ScalarFieldString},
		},
	})
	if err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	if _, err := svc.UpsertDocuments(ctx, "race_docs", UpsertDocumentsRequest{
		Documents: []Document{
			{ID: "a", Content: "alpha", Embedding: []float32{1, 0}, Meta: map[string]any{"tenant": "red"}},
			{ID: "b", Content: "beta", Embedding: []float32{0.9, 0.1}, Meta: map[string]any{"tenant": "red"}},
			{ID: "c", Content: "gamma", Embedding: []float32{0, 1}, Meta: map[string]any{"tenant": "blue"}},
		},
		DeferVectorIndexRebuild: true,
	}); err != nil {
		t.Fatalf("UpsertDocuments: %v", err)
	}
	if _, err := svc.OptimizeIndex(ctx, "race_docs", OptimizeIndexRequest{}); err != nil {
		t.Fatalf("OptimizeIndex: %v", err)
	}
	col, err := svc.manager.OpenCollection("race_docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	encodeDoc := func(doc Document) []byte {
		t.Helper()
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatalf("marshal doc: %v", err)
		}
		return raw
	}

	// Case 1: concurrent scalar mutation on attempt 0 changes doc "a" from tenant="red"
	// to tenant="blue" between prefiltering and ANN search. The service must retry and
	// return only doc "b" (never returning "a" with tenant="blue" for a tenant="red" filter).
	mutatedOnce := false
	svc.denseVectorOrdinaryAfterFilter = func(attempt int) error {
		if attempt == 0 && !mutatedOnce {
			mutatedOnce = true
			raw := encodeDoc(Document{
				ID:        "a",
				Content:   "alpha-blue",
				Embedding: []float32{1, 0},
				Meta:      map[string]any{"tenant": "blue"},
			})
			_, _, err := col.Update([]byte("a"), func([]byte) ([]byte, bool, error) { return raw, true, nil })
			return err
		}
		return nil
	}
	t.Cleanup(func() { svc.denseVectorOrdinaryAfterFilter = nil })

	resp, err := svc.SearchDenseVector(ctx, "race_docs", DenseVectorSearchRequest{
		ExpectedGeneration: info.Generation,
		QueryEmbedding:     []float32{1, 0},
		TopK:               3,
		EfSearch:           8,
		Route:              RouteAnn,
		Filter:             &Filter{Field: "meta.tenant", Operator: "==", Value: "red"},
	})
	if err != nil {
		t.Fatalf("SearchDenseVector with single concurrent mutation: %v", err)
	}
	if !mutatedOnce {
		t.Fatalf("expected concurrent mutation hook to run")
	}
	if len(resp.Documents) != 1 || resp.Documents[0].ID != "b" || resp.Documents[0].Meta["tenant"] != "red" {
		t.Fatalf("expected retry to exclude mutated doc a and return only doc b, got %+v", resp.Documents)
	}

	// Case 2: persistent concurrent mutation across all 3 attempts must fail closed
	// with CodeSnapshotMismatch rather than returning inconsistent filter results.
	svc.denseVectorOrdinaryAfterFilter = func(attempt int) error {
		raw := encodeDoc(Document{
			ID:        "c",
			Content:   "gamma-mutated",
			Embedding: []float32{0, 1},
			Meta:      map[string]any{"tenant": "blue"},
		})
		_, _, err := col.Update([]byte("c"), func([]byte) ([]byte, bool, error) { return raw, true, nil })
		return err
	}
	_, err = svc.SearchDenseVector(ctx, "race_docs", DenseVectorSearchRequest{
		ExpectedGeneration: info.Generation,
		QueryEmbedding:     []float32{1, 0},
		TopK:               3,
		EfSearch:           8,
		Route:              RouteAnn,
		Filter:             &Filter{Field: "meta.tenant", Operator: "==", Value: "red"},
	})
	var svcErr *Error
	if !errors.As(err, &svcErr) || svcErr.Code != CodeSnapshotMismatch {
		t.Fatalf("expected CodeSnapshotMismatch on persistent concurrent mutation, got err=%v", err)
	}
}
