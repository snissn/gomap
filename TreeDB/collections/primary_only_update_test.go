package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openPrimaryOnlyTestDB(tb testing.TB, dir string, profile treedb.Profile) (*treedb.DB, *backenddb.DB, *CollectionManager) {
	tb.Helper()
	opts := treedb.OptionsFor(profile, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open(%s): %v", profile, err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	return owner, backend, NewCollectionManager(backend)
}

func TestPrimaryOnlyJSONAndTemplateV1ActivationAndFallbacks(t *testing.T) {
	t.Parallel()

	formats := []DocumentFormat{
		DocumentFormatJSON,
		DocumentFormatTemplateV1,
	}
	for _, format := range formats {
		format := format
		t.Run(string(format), func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			owner, _, mgr := openPrimaryOnlyTestDB(t, dir, treedb.ProfileCommandWALRelaxed)
			closed := false
			defer func() {
				if !closed {
					_ = owner.Close()
				}
			}()

			meta := &CollectionMeta{
				Name: "users",
				Options: CollectionOptions{
					DocumentFormat: format,
				},
				Indexes: []IndexDefinition{
					{Name: "email_unique", Field: "email", ValueType: IndexValueString, Unique: true},
					{Name: "city_idx", Field: "city", ValueType: IndexValueString},
					{Name: "meta_tag_idx", Field: "meta.tag", ValueType: IndexValueString},
					{
						Name:      "city_tier_compound",
						ValueType: IndexValueBSONOrderedV2,
						Components: []IndexComponent{
							{Field: "city", Direction: IndexDirectionAscending},
							{Field: "tier", Direction: IndexDirectionAscending},
						},
					},
				},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("users")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			seedDocs := []struct {
				id  string
				raw string
			}{
				{"u1", `{"_id":"u1","email":"a@x.com","city":"NYC","active":true,"tier":"gold","score":10,"updated":false,"meta":{"tag":"t1"}}`},
				{"u2", `{"_id":"u2","email":"b@x.com","city":"LA","active":true,"tier":"silver","score":20,"updated":false,"meta":{"tag":"t2"}}`},
			}
			for _, sd := range seedDocs {
				payload := []byte(sd.raw)
				if format == DocumentFormatTemplateV1 {
					payload, err = EncodeTemplateV1DocumentJSON(payload)
					if err != nil {
						t.Fatalf("EncodeTemplateV1DocumentJSON(%s): %v", sd.id, err)
					}
				}
				if _, err := col.Insert([]byte(sd.id), payload); err != nil {
					t.Fatalf("Insert(%s): %v", sd.id, err)
				}
			}

			// 1. Positive activation proof: non-indexed fields must set primary-only g.plan with len(additional)==0.
			tx, err := col.nativeJSON.beginPreparedPooled("users")
			if err != nil {
				t.Fatalf("beginPreparedPooled: %v", err)
			}
			g := tx.binding("users")
			if format == DocumentFormatJSON {
				_, err = tx.updatePrimaryOnlyJSONMutationBatchIntoDst("users", []JSONMutationBatchItem{{
					DocumentID: []byte("u1"),
					Mutation: DocumentMutation{Ops: []FieldMutation{
						{Op: FieldOpSet, Path: "score", Value: FieldInt64(11)},
						{Op: FieldOpSet, Path: "updated", Value: FieldBool(true)},
					}},
				}}, nil)
			} else {
				_, _, err = tx.updateTemplateV1PatchBatchInto("users", []TemplateV1PatchBatchItem{{
					DocumentID: []byte("u1"),
					Patches: []TemplateV1FieldPatch{
						PatchSetInt64("score", 11),
						PatchSetBool("updated", true),
					},
				}}, false)
			}
			if err != nil {
				_ = tx.releasePooled()
				t.Fatalf("primaryOnly stage failed: %v", err)
			}
			if g.plan == nil || len(g.plan.additional) != 0 {
				_ = tx.releasePooled()
				t.Fatalf("expected primaryOnly g.plan with 0 additional domains, got plan=%v additional=%d", g.plan != nil, len(g.plan.additional))
			}
			if err := tx.commitNativePlanWithJournal(false, nil, false, nil, nil, nil, nil, nil); err != nil {
				_ = tx.releasePooled()
				t.Fatalf("commit primaryOnly: %v", err)
			}
			if err := tx.releasePooled(); err != nil {
				t.Fatalf("releasePooled: %v", err)
			}

			// 2. Public MutateDocument on non-indexed field.
			res, err := col.MutateDocument([]byte("u1"), DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpSet, Path: "score", Value: FieldInt64(42)},
			}}, MutateOptions{})
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument non-indexed: res=%+v err=%v", res, err)
			}

			// 3. Missing _id returns MatchedCount=0, ModifiedCount=0.
			res, err = col.MutateDocument([]byte("missing-id"), DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpSet, Path: "score", Value: FieldInt64(99)},
			}}, MutateOptions{})
			if err != nil || res.MatchedCount != 0 || res.ModifiedCount != 0 {
				t.Fatalf("MutateDocument missing: res=%+v err=%v", res, err)
			}

			// 4. Negative fallback: mutating indexed field "city" must update secondary index.
			res, err = col.MutateDocument([]byte("u1"), DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpSet, Path: "city", Value: FieldString("SF")},
			}}, MutateOptions{})
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument indexed city: res=%+v err=%v", res, err)
			}
			ids, err := col.FindByIndex("city_idx", "NYC")
			if err != nil || len(ids) != 0 {
				t.Fatalf("FindByIndex(NYC) after city change = (%v, %v), want empty", ids, err)
			}
			ids, err = col.FindByIndex("city_idx", "SF")
			if err != nil || len(ids) != 1 || string(ids[0]) != "u1" {
				t.Fatalf("FindByIndex(SF) after city change = (%v, %v), want [u1]", ids, err)
			}

			// 5. Negative fallback: mutating nested indexed path "meta.tag".
			res, err = col.MutateDocument([]byte("u1"), DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpSet, Path: "meta.tag", Value: FieldString("t1-new")},
			}}, MutateOptions{})
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument meta.tag: res=%+v err=%v", res, err)
			}
			ids, err = col.FindByIndex("meta_tag_idx", "t1-new")
			if err != nil || len(ids) != 1 || string(ids[0]) != "u1" {
				t.Fatalf("FindByIndex(t1-new) = (%v, %v), want [u1]", ids, err)
			}

			// 6. Negative fallback: mutating compound index component "tier".
			res, err = col.MutateDocument([]byte("u1"), DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpSet, Path: "tier", Value: FieldString("platinum")},
			}}, MutateOptions{})
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument tier: res=%+v err=%v", res, err)
			}

			// 7. Negative fallback: unique index conflict on "email".
			_, err = col.MutateDocument([]byte("u1"), DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpSet, Path: "email", Value: FieldString("b@x.com")},
			}}, MutateOptions{})
			if !errors.Is(err, ErrUniqueIndexConflict) {
				t.Fatalf("expected ErrUniqueIndexConflict, got %v", err)
			}

			// 8. Template-v1 new field (template transition) must fall back and persist new template.
			res, err = col.MutateDocument([]byte("u1"), DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpSet, Path: "brand_new_field", Value: FieldString("hello")},
			}}, MutateOptions{})
			if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
				t.Fatalf("MutateDocument brand_new_field: res=%+v err=%v", res, err)
			}

			// 9. Reopen verification.
			if err := owner.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			closed = true
			owner2, _, mgr2 := openPrimaryOnlyTestDB(t, dir, treedb.ProfileCommandWALRelaxed)
			defer func() { _ = owner2.Close() }()
			col2, err := mgr2.OpenCollection("users")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}
			raw, err := col2.Get([]byte("u1"))
			if err != nil {
				t.Fatalf("Get(u1) after reopen: %v", err)
			}
			jsonBytes := raw
			if format == DocumentFormatTemplateV1 {
				mat, err := col2.NewStoredDocumentJSONMaterializer()
				if err != nil {
					t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
				}
				jsonBytes, err = mat.StoredDocumentJSON(raw)
				_ = mat.Close()
				if err != nil {
					t.Fatalf("Materialize: %v", err)
				}
			}
			var decoded map[string]any
			if err := json.Unmarshal(jsonBytes, &decoded); err != nil {
				t.Fatalf("Unmarshal(%s): %v", string(jsonBytes), err)
			}
			if decoded["score"] != float64(42) || decoded["city"] != "SF" || decoded["brand_new_field"] != "hello" {
				t.Fatalf("unexpected doc after reopen: %v", decoded)
			}
			ids, err = col2.FindByIndex("city_idx", "SF")
			if err != nil || len(ids) != 1 || string(ids[0]) != "u1" {
				t.Fatalf("FindByIndex(SF) after reopen = (%v, %v), want [u1]", ids, err)
			}
		})
	}
}

func TestPrimaryOnlyConcurrentSameIDNoLostUpdates(t *testing.T) {
	t.Parallel()

	formats := []DocumentFormat{
		DocumentFormatJSON,
		DocumentFormatTemplateV1,
	}
	for _, format := range formats {
		format := format
		t.Run(string(format), func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			owner, _, mgr := openPrimaryOnlyTestDB(t, dir, treedb.ProfileCommandWALRelaxed)
			defer func() { _ = owner.Close() }()

			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "counters",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{Name: "email_idx", Field: "email", ValueType: IndexValueString},
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("counters")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			doc := []byte(`{"_id":"c1","email":"c1@x.com","count":0}`)
			if format == DocumentFormatTemplateV1 {
				doc, err = EncodeTemplateV1DocumentJSON(doc)
				if err != nil {
					t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
				}
			}
			if _, err := col.Insert([]byte("c1"), doc); err != nil {
				t.Fatalf("Insert: %v", err)
			}

			const workers = 8
			const perWorker = 25
			var wg sync.WaitGroup
			errCh := make(chan error, workers*perWorker)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < perWorker; i++ {
						res, err := col.MutateDocument([]byte("c1"), DocumentMutation{
							Ops: []FieldMutation{{Op: FieldOpInc, Path: "count", Value: FieldInt64(1)}},
						}, MutateOptions{})
						if err != nil {
							errCh <- err
							return
						}
						if res.MatchedCount != 1 || res.ModifiedCount != 1 {
							errCh <- fmt.Errorf("unexpected res %+v", res)
							return
						}
					}
				}()
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("concurrent same-id update failed: %v", err)
			}

			raw, err := col.Get([]byte("c1"))
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if format == DocumentFormatTemplateV1 {
				mat, err := col.NewStoredDocumentJSONMaterializer()
				if err != nil {
					t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
				}
				raw, err = mat.StoredDocumentJSON(raw)
				_ = mat.Close()
				if err != nil {
					t.Fatalf("Materialize: %v", err)
				}
			}
			var decoded map[string]any
			if err := json.Unmarshal(raw, &decoded); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if got := int(decoded["count"].(float64)); got != workers*perWorker {
				t.Fatalf("final count=%d want %d (lost updates!)", got, workers*perWorker)
			}
		})
	}
}

func TestPrimaryOnlyEligibilityPredicate(t *testing.T) {
	t.Parallel()

	baseMeta := &CollectionMeta{
		Name:    "docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		Indexes: []IndexDefinition{
			{Name: "email_1", Field: "email", ValueType: IndexValueString, Unique: true},
			{Name: "meta_tag_1", Field: "meta.tag", ValueType: IndexValueString},
			{
				Name:      "partial_1",
				Field:     "tier",
				ValueType: IndexValueString,
				PartialFilter: &IndexPartialFilter{
					Conditions: []IndexPartialCondition{{Field: "active", Op: IndexPartialOpEq, Value: true}},
				},
			},
		},
	}

	if documentMutationMayTouchAnyIndex(baseMeta, DocumentMutation{Ops: []FieldMutation{
		{Op: FieldOpSet, Path: "score", Value: FieldInt64(1)},
		{Op: FieldOpSet, Path: "meta.other", Value: FieldString("x")},
	}}) {
		t.Fatal("expected non-indexed score/meta.other mutation to be primaryOnly eligible")
	}
	for _, tc := range []struct {
		name string
		mut  DocumentMutation
	}{
		{"direct_indexed", DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "email", Value: FieldString("a")}}}},
		{"parent_of_nested_index", DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "meta", Value: FieldRawJSON([]byte(`{}`))}}}},
		{"child_of_indexed", DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "email.sub", Value: FieldString("a")}}}},
		{"partial_filter_field", DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "active", Value: FieldBool(false)}}}},
		{"rename_target_indexed", DocumentMutation{Ops: []FieldMutation{{Op: FieldOpRename, Path: "score", TargetPath: "email"}}}},
		{"wildcard_path", DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "a.*", Value: FieldInt64(1)}}}},
		{"escaped_path", DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: `a\.b`, Value: FieldInt64(1)}}}},
		{"invalid_utf8_path", DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: string([]byte{0xff, 0xfe}), Value: FieldInt64(1)}}}},
	} {
		if !documentMutationMayTouchAnyIndex(baseMeta, tc.mut) {
			t.Errorf("%s: expected mutation to be ineligible for primaryOnly", tc.name)
		}
	}

	// Text/vector/RowSchema/ColumnSidecars must all fail closed.
	withText := *baseMeta
	withText.TextIndexes = []TextIndexDefinition{{Name: "t1"}}
	if metaSupportsPrimaryOnlyNonIndexedUpdate(&withText) {
		t.Fatal("expected TextIndexes to disable primaryOnly")
	}
	withVec := *baseMeta
	withVec.VectorIndexes = []VectorIndexDefinition{{Name: "v1", Field: "vec"}}
	if metaSupportsPrimaryOnlyNonIndexedUpdate(&withVec) {
		t.Fatal("expected VectorIndexes to disable primaryOnly")
	}
	withRowSchema := *baseMeta
	withRowSchema.Options.RowSchema = &RowSchema{}
	if metaSupportsPrimaryOnlyNonIndexedUpdate(&withRowSchema) {
		t.Fatal("expected RowSchema to disable primaryOnly")
	}
}

func TestUpdateJSONMutationBatchValidatesMutations(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	owner, _, mgr := openPrimaryOnlyTestDB(t, dir, treedb.ProfileCommandWALRelaxed)
	defer func() { _ = owner.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "validate_json_batch",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("validate_json_batch")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), []byte(`{"_id":"d1","score":1}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Attempting to $set immutable _id must be rejected with an indexed UpdateBatchItemError.
	_, _, err = col.UpdateJSONMutationBatchIfNoSecondaryUniqueIndexChanges([]JSONMutationBatchItem{
		{
			DocumentID: []byte("d1"),
			Mutation: DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpSet, Path: "_id", Value: FieldString("hacked")},
			}},
		},
	})
	if err == nil {
		t.Fatal("expected error when $set mutates _id, got nil")
	}
	var itemErr *UpdateBatchItemError
	if !errors.As(err, &itemErr) || itemErr.Index != 0 {
		t.Fatalf("expected UpdateBatchItemError at index 0, got %T: %v", err, err)
	}

	// Empty mutation must also be rejected with an indexed error.
	_, _, err = col.UpdateJSONMutationBatchIfNoSecondaryUniqueIndexChanges([]JSONMutationBatchItem{
		{
			DocumentID: []byte("d1"),
			Mutation:   DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "score", Value: FieldInt64(2)}}},
		},
		{
			DocumentID: []byte("d1"),
			Mutation:   DocumentMutation{},
		},
	})
	if err == nil {
		t.Fatal("expected error for empty mutation at index 1, got nil")
	}
	itemErr = nil
	if !errors.As(err, &itemErr) || itemErr.Index != 1 {
		t.Fatalf("expected UpdateBatchItemError at index 1, got %T: %v", err, err)
	}

	// Duplicate document IDs in a batch must be rejected.
	_, _, err = col.UpdateJSONMutationBatchIfNoSecondaryUniqueIndexChanges([]JSONMutationBatchItem{
		{
			DocumentID: []byte("d1"),
			Mutation:   DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "score", Value: FieldInt64(2)}}},
		},
		{
			DocumentID: []byte("d1"),
			Mutation:   DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "score", Value: FieldInt64(3)}}},
		},
	})
	if !errors.Is(err, ErrDuplicateDocumentID) {
		t.Fatalf("expected ErrDuplicateDocumentID for duplicate IDs, got %v", err)
	}

	// Original document must remain completely untouched.
	raw, err := col.Get([]byte("d1"))
	if err != nil {
		t.Fatalf("Get(d1): %v", err)
	}
	if string(raw) != `{"_id":"d1","score":1}` {
		t.Fatalf("expected untouched doc, got %s", string(raw))
	}
}

func TestPrimaryOnlyTemplateV1BatchNewTemplateSameDocFallback(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	owner, _, mgr := openPrimaryOnlyTestDB(t, dir, treedb.ProfileCommandWALRelaxed)
	closed := false
	defer func() {
		if !closed {
			_ = owner.Close()
		}
	}()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "unindexed_tv1",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("unindexed_tv1")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	doc, err := EncodeTemplateV1DocumentJSON([]byte(`{"_id":"d1","status":"init"}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), doc); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Same batch adds a new field ("extra", introducing a new template) and then
	// patches "status" on the same document ID; fallback must preserve the updated
	// templateResolver containing the newly created template.
	results, _, err := col.UpdateTemplateV1PatchBatch([]TemplateV1PatchBatchItem{
		{DocumentID: []byte("d1"), Patches: []TemplateV1FieldPatch{PatchSetString("extra", "v1")}},
		{DocumentID: []byte("d1"), Patches: []TemplateV1FieldPatch{PatchSetString("status", "done")}},
	})
	if err != nil {
		t.Fatalf("UpdateTemplateV1PatchBatch: %v", err)
	}
	if len(results) != 2 || !results[0].Modified || !results[1].Modified {
		t.Fatalf("unexpected results: %+v", results)
	}

	if err := owner.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	owner2, _, mgr2 := openPrimaryOnlyTestDB(t, dir, treedb.ProfileCommandWALRelaxed)
	defer func() { _ = owner2.Close() }()
	col2, err := mgr2.OpenCollection("unindexed_tv1")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	raw, err := col2.Get([]byte("d1"))
	if err != nil {
		t.Fatalf("Get(d1): %v", err)
	}
	mat, err := col2.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	jsonBytes, err := mat.StoredDocumentJSON(raw)
	_ = mat.Close()
	if err != nil {
		t.Fatalf("StoredDocumentJSON: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(jsonBytes, &decoded); err != nil {
		t.Fatalf("Unmarshal(%s): %v", string(jsonBytes), err)
	}
	if decoded["extra"] != "v1" || decoded["status"] != "done" {
		t.Fatalf("unexpected doc after reopen: %v", decoded)
	}
}

func BenchmarkPrimaryOnlyMutateDocument(b *testing.B) {
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
		b.Run(string(format), func(b *testing.B) {
			dir := b.TempDir()
			owner, _, mgr := openPrimaryOnlyTestDB(b, dir, treedb.ProfileNoWALFast)
			defer func() { _ = owner.Close() }()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "bench",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{Name: "email_1", Field: "email", ValueType: IndexValueString, Unique: true},
					{Name: "city_1", Field: "city", ValueType: IndexValueString},
				},
			}); err != nil {
				b.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("bench")
			if err != nil {
				b.Fatalf("OpenCollection: %v", err)
			}
			id := []byte("doc-000001")
			raw := []byte(`{"_id":"doc-000001","email":"u1@example.com","city":"NYC","updated":false,"update_seq":0,"score":100}`)
			if format == DocumentFormatTemplateV1 {
				raw, err = EncodeTemplateV1DocumentJSON(raw)
				if err != nil {
					b.Fatalf("encode: %v", err)
				}
			}
			if _, err := col.Insert(id, raw); err != nil {
				b.Fatalf("Insert: %v", err)
			}
			// Warm template transition once if needed.
			_, err = col.MutateDocument(id, DocumentMutation{Ops: []FieldMutation{
				{Op: FieldOpSet, Path: "updated", Value: FieldBool(true)},
				{Op: FieldOpSet, Path: "update_seq", Value: FieldInt64(1)},
			}}, MutateOptions{})
			if err != nil {
				b.Fatalf("warmup: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := col.MutateDocument(id, DocumentMutation{Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "updated", Value: FieldBool(true)},
					{Op: FieldOpSet, Path: "update_seq", Value: FieldInt64(int64(i + 2))},
				}}, MutateOptions{})
				if err != nil || res.ModifiedCount != 1 {
					b.Fatalf("MutateDocument: res=%+v err=%v", res, err)
				}
			}
		})
	}
}

func TestPrimaryOnlyBSONBatchMemtableInPlaceAndChangeStreamPreImage(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	owner, _, mgr := openPrimaryOnlyTestDB(t, dir, treedb.ProfileCommandWALRelaxed)
	defer func() { _ = owner.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "bson_u7",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bson_u7")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const nDocs = 16
	ids := make([][]byte, nDocs)
	for i := 0; i < nDocs; i++ {
		id := fmt.Sprintf("doc-%04d", i)
		ids[i] = []byte(id)
		doc, err := bson.Marshal(bson.D{
			{Key: "_id", Value: id},
			{Key: "seq", Value: int64(0)},
			{Key: "tag", Value: "init-tag"},
			{Key: "pad", Value: "0123456789abcdef0123456789abcdef"},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := col.Insert(ids[i], doc); err != nil {
			t.Fatalf("Insert(%s): %v", id, err)
		}
	}

	// Wave 1 (no change stream, memtable-resident docs -> skipOpeningClone + in-place patch).
	items := make([]BSONSetUpdateBatchItem, nDocs)
	for i := 0; i < nDocs; i++ {
		items[i] = BSONSetUpdateBatchItem{
			DocumentID: ids[i],
			Fields: []BSONSetField{
				{Key: "seq", Value: mustBSONRawValue(t, int64(100+i))},
			},
		}
	}
	results, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(items)
	if err != nil || !batched {
		t.Fatalf("UpdateBSONSetBatch wave 1: batched=%v err=%v", batched, err)
	}
	if len(results) != nDocs {
		t.Fatalf("wave 1 len=%d want %d", len(results), nDocs)
	}
	for i, r := range results {
		if !r.Matched || !r.Modified {
			t.Fatalf("wave 1[%d]=%+v want matched+modified", i, r)
		}
	}

	// Wave 2 (after checkpoint, disk-resident docs -> skipOpeningClone + in-place patch).
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	diskItems := []BSONSetUpdateBatchItem{
		{DocumentID: ids[0], Fields: []BSONSetField{{Key: "seq", Value: mustBSONRawValue(t, int64(203))}}},
		{DocumentID: ids[1], Fields: []BSONSetField{{Key: "seq", Value: mustBSONRawValue(t, int64(204))}}},
		{DocumentID: ids[2], Fields: []BSONSetField{{Key: "seq", Value: mustBSONRawValue(t, int64(205))}}},
	}
	diskRes, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(diskItems)
	if err != nil || !batched {
		t.Fatalf("UpdateBSONSetBatch disk wave: batched=%v err=%v", batched, err)
	}
	for i, r := range diskRes {
		if !r.Matched || !r.Modified {
			t.Fatalf("disk wave[%d]=%+v want matched+modified", i, r)
		}
	}
	raw0, err := col.Get(ids[0])
	if err != nil {
		t.Fatalf("Get(doc-0000): %v", err)
	}
	var m0 bson.M
	if err := bson.Unmarshal(raw0, &m0); err != nil {
		t.Fatalf("bson.Unmarshal: %v", err)
	}
	if got := m0["seq"].(int64); got != 203 {
		t.Fatalf("doc-0000 seq=%d want 203", got)
	}

	// Wave 3 (with active change stream: prior document pre-image must be preserved, not sentinel).
	stream, err := mgr.Watch(context.Background(), WatchOptions{
		Collection: "bson_u7",
	})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = stream.Close() }()

	csItems := []BSONSetUpdateBatchItem{
		{DocumentID: ids[0], Fields: []BSONSetField{{Key: "seq", Value: mustBSONRawValue(t, int64(301))}}},
		{DocumentID: ids[1], Fields: []BSONSetField{{Key: "seq", Value: mustBSONRawValue(t, int64(302))}}},
	}
	if _, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(csItems); err != nil || !batched {
		t.Fatalf("UpdateBSONSetBatch with change stream: batched=%v err=%v", batched, err)
	}
	ev := nextChangeEventWithTimeout(t, stream, 2*time.Second)
	if len(ev.PriorDocument) == 0 {
		t.Fatalf("expected non-empty PriorDocument when change stream is active")
	}
	var mb bson.M
	if err := bson.Unmarshal(ev.PriorDocument, &mb); err != nil {
		t.Fatalf("bson.Unmarshal(before): %v", err)
	}
	if got := mb["seq"].(int64); got != 203 {
		t.Fatalf("change stream before seq=%d want 203", got)
	}
}

func BenchmarkPrimaryOnlyBSONBatchUpdate16(b *testing.B) {
	dir := b.TempDir()
	owner, _, mgr := openPrimaryOnlyTestDB(b, dir, treedb.ProfileCommandWALRelaxed)
	defer func() { _ = owner.Close() }()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "bench_bson",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bench_bson")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	const nDocs = 1024
	ids := make([][]byte, nDocs)
	for i := 0; i < nDocs; i++ {
		id := fmt.Sprintf("doc-%06d", i)
		ids[i] = []byte(id)
		doc, err := bson.Marshal(bson.D{
			{Key: "_id", Value: id},
			{Key: "seq", Value: int64(0)},
			{Key: "status", Value: "active"},
			{Key: "payload", Value: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
		})
		if err != nil {
			b.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := col.Insert(ids[i], doc); err != nil {
			b.Fatalf("Insert: %v", err)
		}
	}
	items := make([]BSONSetUpdateBatchItem, 16)
	for i := range items {
		items[i] = BSONSetUpdateBatchItem{
			DocumentID: ids[i*17],
			Fields:     []BSONSetField{{Key: "seq", Value: mustBSONRawValue(b, int64(1))}},
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v := mustBSONRawValue(b, int64(i+2))
		for j := range items {
			items[j].Fields[0].Value = v
		}
		res, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(items)
		if err != nil || !batched || len(res) != 16 {
			b.Fatalf("UpdateBSONSetBatch: batched=%v len=%d err=%v", batched, len(res), err)
		}
	}
}
