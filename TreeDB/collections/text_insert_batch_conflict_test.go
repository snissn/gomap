package collections

import (
	"errors"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

func TestInsertBatchDuplicateDocumentIDWithTextV2IndexReturnsDocumentExists(t *testing.T) {
	modes := []struct {
		name       string
		commandWAL bool
		durability backenddb.DurabilityMode
		withScalar bool
		buffered   bool
	}{
		{
			name:       "CommandWAL_Durable_ScalarAndText",
			commandWAL: true,
			durability: backenddb.DurabilityDurable,
			withScalar: true,
		},
		{
			name:       "CommandWAL_Relaxed_ScalarAndText",
			commandWAL: true,
			durability: backenddb.DurabilityWALOnRelaxed,
			withScalar: true,
			buffered:   true,
		},
		{
			name:       "NoCommandWAL_Durable_ScalarAndText",
			commandWAL: false,
			durability: backenddb.DurabilityDurable,
			withScalar: true,
		},
		{
			name:       "NoCommandWAL_Relaxed_ScalarAndText",
			commandWAL: false,
			durability: backenddb.DurabilityWALOnRelaxed,
			withScalar: true,
			buffered:   true,
		},
		{
			name:       "CommandWAL_Durable_TextOnly",
			commandWAL: true,
			durability: backenddb.DurabilityDurable,
			withScalar: false,
		},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db, err := backenddb.Open(backenddb.Options{
				Dir:        dir,
				CommandWAL: tc.commandWAL,
				Durability: tc.durability,
			})
			if err != nil {
				t.Fatalf("backenddb.Open: %v", err)
			}
			mgr := NewCollectionManager(db)
			defer func() {
				if err := mgr.Close(); err != nil {
					t.Errorf("mgr.Close: %v", err)
				}
				if err := db.Close(); err != nil {
					t.Errorf("db.Close: %v", err)
				}
			}()

			meta := &CollectionMeta{
				Name: "docs",
				Options: CollectionOptions{
					BufferedIndexedWrites: tc.buffered,
				},
				TextIndexes: []TextIndexDefinition{
					{
						Name:     "body_text",
						Analyzer: TextAnalyzerSimple,
						Fields:   []TextIndexField{{Field: "body"}},
					},
				},
			}
			if tc.withScalar {
				meta.Indexes = []IndexDefinition{
					{Name: "group_1", Field: "group", ValueType: IndexValueBSONOrderedV2},
					{Name: "code_unique", Field: "code", ValueType: IndexValueBSONOrderedV2, Unique: true},
				}
			}

			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("docs")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			doc0 := []byte(`{"_id":"k-000","group":"g0","code":"c-00","body":"alpha bravo"}`)
			if _, err := col.InsertBatch([][]byte{[]byte("k-000")}, [][]byte{doc0}); err != nil {
				t.Fatalf("initial InsertBatch: %v", err)
			}

			// 1. Single-document duplicate InsertBatch must return ErrDocumentExists (not ErrMalformedTextIndexStorage).
			_, err = col.InsertBatch(
				[][]byte{[]byte("k-000")},
				[][]byte{[]byte(`{"_id":"k-000","group":"g1","code":"c-01","body":"charlie delta"}`)},
			)
			if !errors.Is(err, ErrDocumentExists) {
				t.Fatalf("single-doc duplicate InsertBatch err = %v, want ErrDocumentExists", err)
			}
			if !errors.Is(err, ErrMutationNotAccepted) {
				t.Fatalf("single-doc duplicate InsertBatch err = %v, want ErrMutationNotAccepted", err)
			}

			// 2. Multi-document batch containing an existing ID + a new ID must fail atomically with ErrDocumentExists.
			_, err = col.InsertBatch(
				[][]byte{[]byte("k-000"), []byte("k-004")},
				[][]byte{
					[]byte(`{"_id":"k-000","group":"g1","code":"c-02","body":"charlie"}`),
					[]byte(`{"_id":"k-004","group":"g2","code":"c-04","body":"delta"}`),
				},
			)
			if !errors.Is(err, ErrDocumentExists) {
				t.Fatalf("multi-doc duplicate InsertBatch err = %v, want ErrDocumentExists", err)
			}
			if !errors.Is(err, ErrMutationNotAccepted) {
				t.Fatalf("multi-doc duplicate InsertBatch err = %v, want ErrMutationNotAccepted", err)
			}

			// Verify zero partial write: k-004 must not exist and k-000 + body_text remain intact.
			if _, found, err := col.GetInto([]byte("k-004"), nil); err != nil || found {
				t.Fatalf("GetInto(k-004) after rejected batch = (found=%v, err=%v), want (false, nil)", found, err)
			}
			if raw, found, err := col.GetInto([]byte("k-000"), nil); err != nil || !found || string(raw) != string(doc0) {
				t.Fatalf("GetInto(k-000) after rejected batch = (%q, found=%v, err=%v), want %q", string(raw), found, err, string(doc0))
			}
			resp, err := col.SearchText(TextSearchOptions{IndexName: "body_text", Query: "alpha", TopK: 10})
			if err != nil {
				t.Fatalf("SearchText(alpha): %v", err)
			}
			if len(resp.Results) != 1 || string(resp.Results[0].DocumentID) != "k-000" {
				t.Fatalf("SearchText(alpha) results = %+v, want [k-000]", resp.Results)
			}
			respDelta, err := col.SearchText(TextSearchOptions{IndexName: "body_text", Query: "delta", TopK: 10})
			if err != nil {
				t.Fatalf("SearchText(delta): %v", err)
			}
			if len(respDelta.Results) != 0 {
				t.Fatalf("SearchText(delta) results = %+v, want empty", respDelta.Results)
			}

			// 3. Delete-then-reinsert of k-000 must succeed cleanly and update text index.
			if deleted, err := col.DeleteDocument([]byte("k-000")); err != nil || !deleted {
				t.Fatalf("DeleteDocument(k-000) = (%v, %v), want (true, nil)", deleted, err)
			}
			doc0Reins := []byte(`{"_id":"k-000","group":"g2","code":"c-09","body":"delta"}`)
			if _, err := col.InsertBatch([][]byte{[]byte("k-000")}, [][]byte{doc0Reins}); err != nil {
				t.Fatalf("reinsert k-000 after delete: %v", err)
			}
			respAlphaAfter, err := col.SearchText(TextSearchOptions{IndexName: "body_text", Query: "alpha", TopK: 10})
			if err != nil {
				t.Fatalf("SearchText(alpha after reinsert): %v", err)
			}
			if len(respAlphaAfter.Results) != 0 {
				t.Fatalf("SearchText(alpha after reinsert) = %+v, want empty", respAlphaAfter.Results)
			}
			respDeltaAfter, err := col.SearchText(TextSearchOptions{IndexName: "body_text", Query: "delta", TopK: 10})
			if err != nil {
				t.Fatalf("SearchText(delta after reinsert): %v", err)
			}
			if len(respDeltaAfter.Results) != 1 || string(respDeltaAfter.Results[0].DocumentID) != "k-000" {
				t.Fatalf("SearchText(delta after reinsert) = %+v, want [k-000]", respDeltaAfter.Results)
			}
		})
	}
}
