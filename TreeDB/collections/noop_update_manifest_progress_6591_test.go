package collections

import (
	"encoding/json"
	"fmt"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

// TestCommandWALNoopUpdateAfterBufferedInsertTypedColumns6591 reproduces
// snissn/gomap#6591: on a CommandWAL durable collection with typed columns,
// a buffered InsertBatch followed by a no-op Update on a missing document ID
// previously drained buffered writes inside withCommandWALPublishCoordinatorAdmission
// and then revalidated stale pre-flush plan.meta, failing with a false
// "concurrent schema modification detected [stage=root_descriptor_system_delta diff=manifest_progress]".
func TestCommandWALNoopUpdateAfterBufferedInsertTypedColumns6591(t *testing.T) {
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
		"name": "noop_update_6591",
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
					{"field": "title", "weight": 3}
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
		t.Fatalf("GetCollection: %v", err)
	}

	makeBatch := func(start, count int) ([][]byte, [][]byte) {
		ids := make([][]byte, 0, count)
		docs := make([][]byte, 0, count)
		for i := 0; i < count; i++ {
			id := fmt.Sprintf("doc-%03d", start+i)
			doc := fmt.Sprintf(`{"_id":%q,"category":"alpha","score":%d,"title":"amber beacon","embedding":[0.5,0.5,0.5,0.5]}`, id, start+i)
			ids = append(ids, []byte(id))
			docs = append(docs, []byte(doc))
		}
		return ids, docs
	}

	initIDs, initDocs := makeBatch(0, 6)
	if _, err := col.InsertBatch(initIDs, initDocs); err != nil {
		t.Fatalf("InsertBatch(initial): %v", err)
	}
	if _, err := col.RebuildVectorIndex("emb_vec"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	// Stage buffered writes in c.writeDomain (advancing ActiveManifest on flush).
	bufIDs, bufDocs := makeBatch(6, 2)
	if _, err := col.InsertBatch(bufIDs, bufDocs); err != nil {
		t.Fatalf("InsertBatch(buffered): %v", err)
	}

	// No-op Update targeting a missing document ID must succeed with modified=false.
	_, modified, err := col.Update([]byte("missing-doc-id"), func(current []byte) ([]byte, bool, error) {
		return current, false, nil
	})
	if err != nil {
		t.Fatalf("Update(missing-doc-id) after buffered InsertBatch: %v", err)
	}
	if modified {
		t.Fatalf("Update(missing-doc-id) modified=true want false")
	}

	// Verify all 8 inserted documents remain readable.
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("doc-%03d", i)
		if _, err := col.Get([]byte(id)); err != nil {
			t.Fatalf("Get(%s) after no-op Update: %v", id, err)
		}
	}
}
