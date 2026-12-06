package collections

import (
	"encoding/json"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

// TestTextV2UpdateAfterBufferedInsert6597 reproduces snissn/gomap#6597:
// inserting a document into the buffered write domain of a text-v2 indexed
// collection and immediately calling Update on that document previously planned
// with useBufferedRead=true and failed in appendSingleTextV2IndexMutationDeltas
// with "malformed text index storage: missing live text-v2 ordinal for delete".
func TestTextV2UpdateAfterBufferedInsert6597(t *testing.T) {
	dir := t.TempDir()
	rawDB, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: true,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer rawDB.Close()

	mgr := NewCollectionManager(rawDB)
	defer mgr.Close()

	var meta CollectionMeta
	const rawMeta = `{
		"name": "text_v2_buffered_update_6597",
		"options": {
			"document_format": "json",
			"primary_layout": "row",
			"column_store": {
				"enabled": true,
				"retained_payload": "full",
				"retained_payload_encoding": "json",
				"columns": [
					{"name": "score", "path": "score", "value_type": "int64"},
					{"name": "category", "path": "category", "value_type": "string"},
					{"name": "embedding", "path": "embedding", "value_type": "float32_vector", "vector_dims": 4, "owner": "typed_column_part"}
				]
			}
		},
		"indexes": [
			{"name": "category_idx", "field": "category", "value_type": "string"},
			{"name": "score_idx", "field": "score", "value_type": "int64"}
		],
		"text_indexes": [
			{
				"name": "lexical_v2",
				"version": "v2",
				"store_positions": true,
				"fields": [
					{"field": "title", "weight": 3},
					{"field": "body", "weight": 1}
				]
			}
		],
		"vector_indexes": [
			{
				"name": "emb_vec",
				"field": "embedding",
				"metric": "cosine",
				"dimensions": 4,
				"m": 8,
				"strategy": "column_graph"
			}
		]
	}`
	if err := json.Unmarshal([]byte(rawMeta), &meta); err != nil {
		t.Fatalf("unmarshal meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Stage doc-018 via InsertBatch (buffered in c.writeDomain).
	initIDs := [][]byte{[]byte("doc-017"), []byte("doc-018"), []byte("doc-019")}
	initDocs := [][]byte{
		[]byte(`{"_id":"doc-017","category":"alpha","score":1,"title":"amber beacon","body":"cobalt harbor","embedding":[1,0,0,0]}`),
		[]byte(`{"_id":"doc-018","category":"beta","score":2,"title":"amber falcon","body":"ember granite","embedding":[0,1,0,0]}`),
		[]byte(`{"_id":"doc-019","category":"gamma","score":3,"title":"dynamo harbor","body":"beacon cobalt","embedding":[0,0,1,0]}`),
	}
	if _, err := col.InsertBatch(initIDs, initDocs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Immediately update doc-018 while still buffered; must flush/replan cleanly
	// and update the text-v2 index without ErrMalformedTextIndexStorage.
	updatedDoc := []byte(`{"_id":"doc-018","category":"beta","score":20,"title":"granite dynamo","body":"cobalt beacon","embedding":[0,1,0,0]}`)
	_, modified, err := col.Update([]byte("doc-018"), func(current []byte) ([]byte, bool, error) {
		return updatedDoc, true, nil
	})
	if err != nil {
		t.Fatalf("Update(doc-018) immediately after buffered InsertBatch: %v", err)
	}
	if !modified {
		t.Fatalf("Update(doc-018) modified=false want true")
	}

	// Verify old term ("falcon") no longer matches doc-018 and new term ("dynamo") does.
	oldResp, err := col.SearchText(TextSearchOptions{IndexName: "lexical_v2", Query: "falcon", TopK: 10})
	if err != nil {
		t.Fatalf("SearchText(falcon): %v", err)
	}
	for _, h := range oldResp.Results {
		if string(h.DocumentID) == "doc-018" {
			t.Fatalf("stale text-v2 hit for doc-018 on removed term 'falcon'")
		}
	}
	newResp, err := col.SearchText(TextSearchOptions{IndexName: "lexical_v2", Query: "dynamo", TopK: 10})
	if err != nil {
		t.Fatalf("SearchText(dynamo): %v", err)
	}
	found := false
	for _, h := range newResp.Results {
		if string(h.DocumentID) == "doc-018" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("missing updated text-v2 hit for doc-018 on term 'dynamo' (results=%v)", newResp.Results)
	}
	got, err := col.Get([]byte("doc-018"))
	if err != nil {
		t.Fatalf("Get(doc-018): %v", err)
	}
	if !strings.Contains(string(got), "granite dynamo") {
		t.Fatalf("Get(doc-018)=%q want updated title", string(got))
	}
}
