package nativewire

import (
	"context"
	"encoding/binary"
	"math"
	"testing"

	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestNativeWireOnlineVectorTextAndExtendedSecondaryIndexDDL(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)

	ctx := context.Background()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	_, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name: "docs",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	v0, err := client.CurrentCatalogVersion(ctx)
	if err != nil {
		t.Fatalf("CurrentCatalogVersion: %v", err)
	}

	meta, err := client.CreateVectorIndex(ctx, "docs", collections.VectorIndexDefinition{
		Name:           "vec_l2",
		Field:          "embedding",
		Dimensions:     4,
		Metric:         collections.VectorMetricL2,
		Strategy:       collections.VectorIndexStrategyColumnGraph,
		Encoding:       collections.VectorIndexEncodingFloat32,
		M:              8,
		EfConstruction: 32,
		EfSearch:       16,
	})
	if err != nil {
		t.Fatalf("CreateVectorIndex: %v", err)
	}
	if len(meta.VectorIndexes) != 1 || meta.VectorIndexes[0].Name != "vec_l2" || meta.VectorIndexes[0].Metric != collections.VectorMetricL2 {
		t.Fatalf("unexpected vector indexes after create: %+v", meta.VectorIndexes)
	}
	v1, err := client.CurrentCatalogVersion(ctx)
	if err != nil || v1 <= v0 {
		t.Fatalf("expected catalog version bump after CreateVectorIndex: v0=%d v1=%d err=%v", v0, v1, err)
	}

	meta, err = client.CreateTextIndex(ctx, "docs", collections.TextIndexDefinition{
		Name:           "txt_body",
		Version:        collections.TextIndexVersionV2,
		StorePositions: true,
		Fields: []collections.TextIndexField{
			{Field: "title", Weight: 2.0},
			{Field: "body", Weight: 1.0},
		},
	})
	if err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if len(meta.TextIndexes) != 1 || meta.TextIndexes[0].Name != "txt_body" || !meta.TextIndexes[0].StorePositions {
		t.Fatalf("unexpected text indexes after create: %+v", meta.TextIndexes)
	}
	v2, err := client.CurrentCatalogVersion(ctx)
	if err != nil || v2 <= v1 {
		t.Fatalf("expected catalog version bump after CreateTextIndex: v1=%d v2=%d err=%v", v1, v2, err)
	}

	ttl := int64(600)
	meta, err = client.CreateIndex(ctx, "docs", collections.IndexDefinition{
		Name:               "idx_ext",
		Field:              "ts",
		ValueType:          collections.IndexValueInt64,
		Sparse:             true,
		ExpireAfterSeconds: &ttl,
		PartialFilter: &collections.IndexPartialFilter{
			Conditions: []collections.IndexPartialCondition{
				{Field: "active", Op: collections.IndexPartialOpEq, Value: true},
				{Field: "score", Op: collections.IndexPartialOpGte, Value: int64(5)},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateIndex extended: %v", err)
	}
	if len(meta.Indexes) != 1 || !meta.Indexes[0].Sparse || meta.Indexes[0].ExpireAfterSeconds == nil || *meta.Indexes[0].ExpireAfterSeconds != 600 || meta.Indexes[0].PartialFilter == nil || len(meta.Indexes[0].PartialFilter.Conditions) != 2 {
		t.Fatalf("extended index options not preserved in CreateIndex response: %+v", meta.Indexes)
	}

	listedIndexes, err := client.ListIndexes(ctx, "docs")
	if err != nil {
		t.Fatalf("ListIndexes: %v", err)
	}
	if len(listedIndexes) != 1 || !listedIndexes[0].Sparse || listedIndexes[0].ExpireAfterSeconds == nil || *listedIndexes[0].ExpireAfterSeconds != 600 || listedIndexes[0].PartialFilter == nil {
		t.Fatalf("extended index options not preserved in ListIndexes: %+v", listedIndexes)
	}
	listedCols, err := client.ListCollections(ctx)
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}
	if len(listedCols) != 1 || len(listedCols[0].VectorIndexes) != 1 || len(listedCols[0].TextIndexes) != 1 || len(listedCols[0].Indexes) != 1 {
		t.Fatalf("ListCollections missing vector/text/extended indexes: %+v", listedCols)
	}

	meta, err = client.DropTextIndex(ctx, "docs", "txt_body")
	if err != nil {
		t.Fatalf("DropTextIndex: %v", err)
	}
	if len(meta.TextIndexes) != 0 {
		t.Fatalf("expected 0 text indexes after DropTextIndex, got %+v", meta.TextIndexes)
	}
	v3, err := client.CurrentCatalogVersion(ctx)
	if err != nil || v3 <= v2 {
		t.Fatalf("expected catalog version bump after DropTextIndex: v2=%d v3=%d err=%v", v2, v3, err)
	}

	meta, err = client.DropVectorIndex(ctx, "docs", "vec_l2")
	if err != nil {
		t.Fatalf("DropVectorIndex: %v", err)
	}
	if len(meta.VectorIndexes) != 0 {
		t.Fatalf("expected 0 vector indexes after DropVectorIndex, got %+v", meta.VectorIndexes)
	}
	v4, err := client.CurrentCatalogVersion(ctx)
	if err != nil || v4 <= v3 {
		t.Fatalf("expected catalog version bump after DropVectorIndex: v3=%d v4=%d err=%v", v3, v4, err)
	}
}

func TestNativeWireIndexDDLForwardsExpectedCatalogVersion(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)

	ctx := context.Background()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name: "docs_guard",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	staleCtx := WithExpectedCatalogVersion(ctx, 999999)
	vecDef := collections.VectorIndexDefinition{
		Name:       "vec_emb",
		Field:      "embedding",
		Dimensions: 4,
		Metric:     collections.VectorMetricCosine,
		Strategy:   collections.VectorIndexStrategyColumnGraph,
		Encoding:   collections.VectorIndexEncodingFloat32,
	}
	if _, err := client.CreateVectorIndex(staleCtx, "docs_guard", vecDef); !isRemoteError(err, iwire.ErrCatalogVersionMismatch) {
		t.Fatalf("CreateVectorIndex with stale catalog version: got %v, want ErrCatalogVersionMismatch", err)
	}
	if _, err := client.CreateVectorIndex(ctx, "docs_guard", vecDef); err != nil {
		t.Fatalf("CreateVectorIndex: %v", err)
	}
	if _, err := client.DropVectorIndex(staleCtx, "docs_guard", "vec_emb"); !isRemoteError(err, iwire.ErrCatalogVersionMismatch) {
		t.Fatalf("DropVectorIndex with stale catalog version: got %v, want ErrCatalogVersionMismatch", err)
	}

	textDef := collections.TextIndexDefinition{
		Name:   "txt_body",
		Fields: []collections.TextIndexField{{Field: "body", Weight: 1}},
	}
	if _, err := client.CreateTextIndex(staleCtx, "docs_guard", textDef); !isRemoteError(err, iwire.ErrCatalogVersionMismatch) {
		t.Fatalf("CreateTextIndex with stale catalog version: got %v, want ErrCatalogVersionMismatch", err)
	}
	if _, err := client.CreateTextIndex(ctx, "docs_guard", textDef); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if _, err := client.DropTextIndex(staleCtx, "docs_guard", "txt_body"); !isRemoteError(err, iwire.ErrCatalogVersionMismatch) {
		t.Fatalf("DropTextIndex with stale catalog version: got %v, want ErrCatalogVersionMismatch", err)
	}
}

func TestNativeWireCreateIndexRejectsInvalidPartialFilter(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)

	ctx := context.Background()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name: "docs_pf",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	_, err := client.CreateIndex(ctx, "docs_pf", collections.IndexDefinition{
		Name:      "idx_bad_pf",
		Field:     "score",
		ValueType: collections.IndexValueString,
		PartialFilter: &collections.IndexPartialFilter{
			Conditions: []collections.IndexPartialCondition{
				{Field: "score", Op: collections.IndexPartialOpGt, Value: math.NaN()},
			},
		},
	})
	if err == nil {
		t.Fatalf("expected Client.CreateIndex to reject math.NaN() in PartialFilter")
	}
}

func TestNativeWireCompoundIndexRoundTrip(t *testing.T) {
	client, _, _ := serveCollectionPipe(t)

	ctx := context.Background()
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
		Name: "compound_docs",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	def := collections.IndexDefinition{
		Name:      "idx_tenant_email_unique",
		ValueType: collections.IndexValueBSONOrderedV2,
		Unique:    true,
		Components: []collections.IndexComponent{
			{Field: "tenant", Direction: collections.IndexDirectionAscending},
			{Field: "email", Direction: collections.IndexDirectionDescending},
		},
	}
	meta, err := client.CreateIndex(ctx, "compound_docs", def)
	if err != nil {
		t.Fatalf("CreateIndex compound: %v", err)
	}
	if len(meta.Indexes) != 1 || len(meta.Indexes[0].Components) != 2 {
		t.Fatalf("CreateIndex response dropped compound components: %+v", meta.Indexes)
	}
	listed, err := client.ListIndexes(ctx, "compound_docs")
	if err != nil {
		t.Fatalf("ListIndexes: %v", err)
	}
	if len(listed) != 1 || !listed[0].Unique || len(listed[0].Components) != 2 ||
		listed[0].Components[0].Field != "tenant" || listed[0].Components[0].Direction != collections.IndexDirectionAscending ||
		listed[0].Components[1].Field != "email" || listed[0].Components[1].Direction != collections.IndexDirectionDescending {
		t.Fatalf("ListIndexes compound round-trip mismatch: %+v", listed)
	}
}

func TestDecodeIndexDefinitionRejectsOversizedComponentCount(t *testing.T) {
	// Build a valid v2 index definition, then replace its trailing component count
	// with math.MaxUint64 to verify the decoder fails closed without panicking.
	base, err := encodeIndexDefinition(collections.IndexDefinition{
		Name:      "idx_sparse",
		Field:     "email",
		ValueType: collections.IndexValueString,
		Sparse:    true,
	})
	if err != nil {
		t.Fatalf("encodeIndexDefinition: %v", err)
	}
	// Strip the encoded 0-length trailing component count byte and append math.MaxUint64.
	malformed := append(append([]byte(nil), base[:len(base)-1]...), binary.AppendUvarint(nil, math.MaxUint64)...)
	if _, err := decodeIndexDefinition(malformed); err == nil {
		t.Fatalf("expected error for compCount=math.MaxUint64, got nil")
	}
}
