package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func openRLSTestManager(t testing.TB) (*backenddb.DB, *CollectionManager) {
	t.Helper()
	database, err := backenddb.Open(backenddb.Options{
		Dir:        t.TempDir(),
		Durability: backenddb.DurabilityWALOnRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(database)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = database.Close()
	})
	return database, mgr
}

func TestRLS_DisabledZeroOverheadAndCompatibility(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	col := mustCreateAndOpenCollection(t, mgr, "rls_disabled")

	if col.RLSEnabled() {
		t.Fatalf("RLSEnabled() = true by default, want false")
	}

	if _, err := col.Insert([]byte("d1"), []byte(`{"tenant_id":"a","v":1}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	got, err := col.Get([]byte("d1"))
	if err != nil || !bytes.Contains(got, []byte(`"v":1`)) {
		t.Fatalf("Get: got=%q err=%v", got, err)
	}
	// Context methods work seamlessly when RLS is disabled without any principal.
	gotCtx, err := col.GetContext(context.Background(), []byte("d1"))
	if err != nil || !bytes.Equal(gotCtx, got) {
		t.Fatalf("GetContext(disabled): got=%q err=%v", gotCtx, err)
	}
	if _, err := col.InsertContext(context.Background(), []byte("d2"), []byte(`{"v":2}`)); err != nil {
		t.Fatalf("InsertContext(disabled): %v", err)
	}
	if err := col.DeleteContext(context.Background(), []byte("d2")); err != nil {
		t.Fatalf("DeleteContext(disabled): %v", err)
	}
}

func TestRLS_FailClosedMissingPrincipal(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	col := mustCreateAndOpenCollection(t, mgr, "rls_fail_closed")
	if _, err := col.Insert([]byte("seed"), []byte(`{"tenant_id":"alpha","secret":"top"}`)); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true})
	if !col.RLSEnabled() {
		t.Fatalf("RLSEnabled() = false after SetRLSPolicy(Enabled: true)")
	}
	if got := col.RLSPolicy().EffectiveTenantField(); got != DefaultRLSTenantField {
		t.Fatalf("EffectiveTenantField() = %q, want %q", got, DefaultRLSTenantField)
	}

	// Non-context methods must fail closed with ErrRLSMissingPrincipal.
	if _, err := col.Get([]byte("seed")); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("Get() err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, _, err := col.GetInto([]byte("seed"), nil); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("GetInto() err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.Insert([]byte("x"), []byte(`{"tenant_id":"alpha"}`)); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("Insert() err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("x")}, [][]byte{[]byte(`{"tenant_id":"alpha"}`)}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("InsertBatch() err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, _, err := col.Update([]byte("seed"), func(cur []byte) ([]byte, bool, error) { return cur, false, nil }); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("Update() err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.Replace([]byte("seed"), []byte(`{"tenant_id":"alpha"}`)); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("Replace() err=%v, want ErrRLSMissingPrincipal", err)
	}
	if err := col.Delete([]byte("seed")); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("Delete() err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.DeleteBatch([][]byte{[]byte("seed")}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("DeleteBatch() err=%v, want ErrRLSMissingPrincipal", err)
	}

	// Context methods with missing principal OR empty TenantID (without AllowBypass) must fail closed.
	badContexts := []context.Context{
		context.Background(),
		WithPrincipal(context.Background(), Principal{SubjectID: "u1"}),
		WithPrincipal(context.Background(), Principal{TenantID: "", Roles: []string{"admin"}}),
	}
	for i, ctx := range badContexts {
		if _, err := col.GetContext(ctx, []byte("seed")); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("case %d GetContext err=%v, want ErrRLSMissingPrincipal", i, err)
		}
		if _, err := col.InsertContext(ctx, []byte("x"), []byte(`{"tenant_id":"alpha"}`)); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("case %d InsertContext err=%v, want ErrRLSMissingPrincipal", i, err)
		}
		if _, err := col.InsertBatchContext(ctx, [][]byte{[]byte("x")}, [][]byte{[]byte(`{"tenant_id":"alpha"}`)}); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("case %d InsertBatchContext err=%v, want ErrRLSMissingPrincipal", i, err)
		}
		if _, _, err := col.UpdateContext(ctx, []byte("seed"), func(cur []byte) ([]byte, bool, error) { return cur, false, nil }); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("case %d UpdateContext err=%v, want ErrRLSMissingPrincipal", i, err)
		}
		if _, err := col.ReplaceContext(ctx, []byte("seed"), []byte(`{"tenant_id":"alpha"}`)); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("case %d ReplaceContext err=%v, want ErrRLSMissingPrincipal", i, err)
		}
		if err := col.DeleteContext(ctx, []byte("seed")); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("case %d DeleteContext err=%v, want ErrRLSMissingPrincipal", i, err)
		}
		if _, err := col.DeleteBatchContext(ctx, [][]byte{[]byte("seed")}); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("case %d DeleteBatchContext err=%v, want ErrRLSMissingPrincipal", i, err)
		}
	}
}

func TestRLS_PointCRUD_JSONAndBSON(t *testing.T) {
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatBSON} {
		t.Run(string(format), func(t *testing.T) {
			_, mgr := openRLSTestManager(t)
			meta := &CollectionMeta{
				Name: "rls_crud_" + string(format),
				Options: CollectionOptions{
					DocumentFormat: format,
				},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

			makeDoc := func(id, tenant, payload string) []byte {
				if format == DocumentFormatBSON {
					d := bson.D{{Key: "_id", Value: id}, {Key: "payload", Value: payload}}
					if tenant != "" {
						d = append(d, bson.E{Key: "tenant_id", Value: tenant})
					}
					raw, err := bson.Marshal(d)
					if err != nil {
						t.Fatalf("bson.Marshal: %v", err)
					}
					return raw
				}
				if tenant == "" {
					return []byte(fmt.Sprintf(`{"_id":%q,"payload":%q}`, id, payload))
				}
				return []byte(fmt.Sprintf(`{"_id":%q,"tenant_id":%q,"payload":%q}`, id, tenant, payload))
			}

			ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a", SubjectID: "alice"})
			ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant-b", SubjectID: "bob"})
			ctxAdmin := WithPrincipal(context.Background(), Principal{SubjectID: "sys", AllowBypass: true})

			// Tenant A inserts own doc.
			if _, err := col.InsertContext(ctxA, []byte("a1"), makeDoc("a1", "tenant-a", "secret-a")); err != nil {
				t.Fatalf("InsertContext(a1): %v", err)
			}
			// Tenant B inserts own doc.
			if _, err := col.InsertContext(ctxB, []byte("b1"), makeDoc("b1", "tenant-b", "secret-b")); err != nil {
				t.Fatalf("InsertContext(b1): %v", err)
			}

			// Cross-tenant insert & missing-tenant insert rejected with ErrRLSDenied.
			if _, err := col.InsertContext(ctxA, []byte("forged"), makeDoc("forged", "tenant-b", "evil")); !errors.Is(err, ErrRLSDenied) {
				t.Fatalf("cross-tenant InsertContext err=%v, want ErrRLSDenied", err)
			}
			if _, err := col.InsertContext(ctxA, []byte("unowned"), makeDoc("unowned", "", "evil")); !errors.Is(err, ErrRLSDenied) {
				t.Fatalf("missing-tenant InsertContext err=%v, want ErrRLSDenied", err)
			}

			// Mixed InsertBatchContext must reject atomically without writing any doc.
			if _, err := col.InsertBatchContext(ctxA,
				[][]byte{[]byte("a2"), []byte("a3"), []byte("bad")},
				[][]byte{makeDoc("a2", "tenant-a", "ok1"), makeDoc("a3", "tenant-a", "ok2"), makeDoc("bad", "tenant-b", "cross")},
			); !errors.Is(err, ErrRLSDenied) {
				t.Fatalf("mixed InsertBatchContext err=%v, want ErrRLSDenied", err)
			}
			if _, err := col.GetContext(ctxA, []byte("a2")); !errors.Is(err, ErrNotFound) {
				t.Fatalf("atomic batch rejection leaked a2: err=%v, want ErrNotFound", err)
			}

			// Valid batch insert succeeds.
			if _, err := col.InsertBatchContext(ctxA,
				[][]byte{[]byte("a2"), []byte("a3")},
				[][]byte{makeDoc("a2", "tenant-a", "ok1"), makeDoc("a3", "tenant-a", "ok2")},
			); err != nil {
				t.Fatalf("valid InsertBatchContext: %v", err)
			}

			// Point Get: own doc visible, cross-tenant doc returns ErrNotFound (same as missing).
			if got, err := col.GetContext(ctxA, []byte("a1")); err != nil || len(got) == 0 {
				t.Fatalf("GetContext(a1): len=%d err=%v", len(got), err)
			}
			if _, err := col.GetContext(ctxA, []byte("b1")); !errors.Is(err, ErrNotFound) {
				t.Fatalf("cross-tenant GetContext(b1) err=%v, want ErrNotFound", err)
			}
			if _, err := col.GetContext(ctxA, []byte("nonexistent")); !errors.Is(err, ErrNotFound) {
				t.Fatalf("missing GetContext err=%v, want ErrNotFound", err)
			}

			// Cross-tenant Update must conceal existence (matched=false, modified=false, err=nil,
			// indistinguishable from a missing ID) and NEVER invoke callback on victim doc.
			callbackInvoked := false
			if matched, modified, err := col.UpdateContext(ctxA, []byte("b1"), func(cur []byte) ([]byte, bool, error) {
				callbackInvoked = true
				return makeDoc("b1", "tenant-a", "hijacked"), true, nil
			}); err != nil || matched || modified {
				t.Fatalf("cross-tenant UpdateContext matched=%v modified=%v err=%v, want false/false/nil", matched, modified, err)
			}
			if callbackInvoked {
				t.Fatalf("UpdateContext invoked callback on cross-tenant victim document")
			}

			// Self-tenant Update attempting to re-tag tenant_id to tenant-b must fail with ErrRLSDenied.
			if _, _, err := col.UpdateContext(ctxA, []byte("a1"), func(cur []byte) ([]byte, bool, error) {
				return makeDoc("a1", "tenant-b", "smuggled"), true, nil
			}); !errors.Is(err, ErrRLSDenied) {
				t.Fatalf("re-tagging UpdateContext err=%v, want ErrRLSDenied", err)
			}

			// Cross-tenant Replace must conceal existence (matched=false, err=nil) without modifying victim.
			if matched, err := col.ReplaceContext(ctxA, []byte("b1"), makeDoc("b1", "tenant-a", "overwritten")); err != nil || matched {
				t.Fatalf("cross-tenant ReplaceContext matched=%v err=%v, want false/nil", matched, err)
			}
			// Cross-tenant DeleteDocument must conceal existence (deleted=false, err=nil) without deleting victim.
			if deleted, err := col.DeleteDocumentContext(ctxA, []byte("b1")); err != nil || deleted {
				t.Fatalf("cross-tenant DeleteDocumentContext deleted=%v err=%v, want false/nil", deleted, err)
			}
			if _, err := col.DeleteBatchContext(ctxA, [][]byte{[]byte("a2"), []byte("b1")}); !errors.Is(err, ErrNotFound) {
				t.Fatalf("mixed DeleteBatchContext err=%v, want ErrNotFound", err)
			}
			// Verify a2 was NOT deleted on failed mixed DeleteBatchContext, and b1 is untouched.
			if _, err := col.GetContext(ctxA, []byte("a2")); err != nil {
				t.Fatalf("a2 should still exist after rejected DeleteBatchContext: %v", err)
			}
			if gotB, err := col.GetContext(ctxB, []byte("b1")); err != nil || !bytes.Contains(gotB, []byte("secret-b")) {
				t.Fatalf("victim b1 mutated or lost: got=%q err=%v", gotB, err)
			}

			// Second handle opened via OpenCollection must enforce the same RLS policy.
			col2, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection second handle: %v", err)
			}
			if _, err := col2.GetContext(ctxA, []byte("b1")); !errors.Is(err, ErrNotFound) {
				t.Fatalf("second handle cross-tenant GetContext err=%v, want ErrNotFound", err)
			}

			// AllowBypass admin can read both tenants.
			if _, err := col.GetContext(ctxAdmin, []byte("a1")); err != nil {
				t.Fatalf("admin GetContext(a1): %v", err)
			}
			if _, err := col.GetContext(ctxAdmin, []byte("b1")); err != nil {
				t.Fatalf("admin GetContext(b1): %v", err)
			}
		})
	}
}

func TestRLS_CustomPredicates_ABAC(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	col := mustCreateAndOpenCollection(t, mgr, "rls_abac")
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, p Principal, doc []byte) (bool, error) {
			tenant, ok := extractRLSTenantValue(doc, DocumentFormatJSON, "tenant_id")
			if !ok || tenant != p.TenantID {
				return false, nil
			}
			dept, ok := extractRLSTenantValue(doc, DocumentFormatJSON, "dept")
			if !ok {
				return false, nil
			}
			for _, role := range p.Roles {
				if role == "dept:"+dept {
					return true, nil
				}
			}
			return false, nil
		},
		WriteCheck: func(_ context.Context, p Principal, doc []byte) error {
			tenant, ok := extractRLSTenantValue(doc, DocumentFormatJSON, "tenant_id")
			if !ok || tenant != p.TenantID {
				return ErrRLSDenied
			}
			for _, role := range p.Roles {
				if role == "writer" {
					return nil
				}
			}
			return ErrRLSDenied
		},
	})

	ctxEngWriter := WithPrincipal(context.Background(), Principal{TenantID: "t1", Roles: []string{"writer", "dept:eng"}})
	ctxHRReader := WithPrincipal(context.Background(), Principal{TenantID: "t1", Roles: []string{"dept:hr"}})

	if _, err := col.InsertContext(ctxHRReader, []byte("d1"), []byte(`{"tenant_id":"t1","dept":"hr"}`)); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("non-writer insert err=%v, want ErrRLSDenied", err)
	}
	if _, err := col.InsertContext(ctxEngWriter, []byte("d1"), []byte(`{"tenant_id":"t1","dept":"eng"}`)); err != nil {
		t.Fatalf("eng writer insert: %v", err)
	}
	if _, err := col.InsertContext(ctxEngWriter, []byte("d2"), []byte(`{"tenant_id":"t1","dept":"hr"}`)); err != nil {
		t.Fatalf("eng writer insert hr doc: %v", err)
	}
	if _, err := col.GetContext(ctxHRReader, []byte("d1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("HR reader reading eng doc err=%v, want ErrNotFound", err)
	}
	if _, err := col.GetContext(ctxHRReader, []byte("d2")); err != nil {
		t.Fatalf("HR reader reading hr doc err=%v, want nil", err)
	}
}

func TestRLS_ChangeStream_Isolation(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	col := mustCreateAndOpenCollection(t, mgr, "rls_stream")
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	// Watch without principal must fail closed.
	if _, err := mgr.Watch(context.Background(), WatchOptions{Collection: "rls_stream"}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("Watch(no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant-b"})
	ctxAdmin := WithPrincipal(context.Background(), Principal{AllowBypass: true})

	csA, err := mgr.Watch(ctxA, WatchOptions{Collection: "rls_stream", FullDocument: "updateLookup"})
	if err != nil {
		t.Fatalf("Watch(A): %v", err)
	}
	defer func() { _ = csA.Close() }()

	csB, err := mgr.Watch(ctxB, WatchOptions{Collection: "rls_stream"})
	if err != nil {
		t.Fatalf("Watch(B): %v", err)
	}
	defer func() { _ = csB.Close() }()

	csAdmin, err := mgr.Watch(ctxAdmin, WatchOptions{Collection: "rls_stream"})
	if err != nil {
		t.Fatalf("Watch(Admin): %v", err)
	}
	defer func() { _ = csAdmin.Close() }()

	// Interleave Tenant B and Tenant A mutations.
	if _, err := col.InsertContext(ctxB, []byte("b1"), []byte(`{"tenant_id":"tenant-b","v":1}`)); err != nil {
		t.Fatalf("insert b1: %v", err)
	}
	if _, err := col.InsertContext(ctxA, []byte("a1"), []byte(`{"tenant_id":"tenant-a","v":1}`)); err != nil {
		t.Fatalf("insert a1: %v", err)
	}
	if _, _, err := col.UpdateContext(ctxB, []byte("b1"), func([]byte) ([]byte, bool, error) {
		return []byte(`{"tenant_id":"tenant-b","v":2}`), true, nil
	}); err != nil {
		t.Fatalf("update b1: %v", err)
	}
	if _, _, err := col.UpdateContext(ctxA, []byte("a1"), func([]byte) ([]byte, bool, error) {
		return []byte(`{"tenant_id":"tenant-a","v":2}`), true, nil
	}); err != nil {
		t.Fatalf("update a1: %v", err)
	}
	if err := col.DeleteContext(ctxB, []byte("b1")); err != nil {
		t.Fatalf("delete b1: %v", err)
	}
	if err := col.DeleteContext(ctxA, []byte("a1")); err != nil {
		t.Fatalf("delete a1: %v", err)
	}

	// Watcher A must see ONLY a1 insert, update, delete.
	for _, wantOp := range []ChangeOperationType{ChangeOpInsert, ChangeOpUpdate, ChangeOpDelete} {
		ev := nextChangeEventWithTimeout(t, csA, 2*time.Second)
		if string(ev.DocumentID) != "a1" || ev.OperationType != wantOp {
			t.Fatalf("csA leaked or wrong event: op=%s id=%q want op=%s id=a1", ev.OperationType, ev.DocumentID, wantOp)
		}
	}
	if ev, ok, err := csA.TryNext(); err != nil || ok {
		t.Fatalf("csA unexpected extra event: ok=%v ev=%+v err=%v", ok, ev, err)
	}

	// Watcher B must see ONLY b1 insert, update, delete.
	for _, wantOp := range []ChangeOperationType{ChangeOpInsert, ChangeOpUpdate, ChangeOpDelete} {
		ev := nextChangeEventWithTimeout(t, csB, 2*time.Second)
		if string(ev.DocumentID) != "b1" || ev.OperationType != wantOp {
			t.Fatalf("csB leaked or wrong event: op=%s id=%q want op=%s id=b1", ev.OperationType, ev.DocumentID, wantOp)
		}
	}
	if ev, ok, err := csB.TryNext(); err != nil || ok {
		t.Fatalf("csB unexpected extra event: ok=%v ev=%+v err=%v", ok, ev, err)
	}

	// Admin watcher sees all 6 events.
	for i := 0; i < 6; i++ {
		_ = nextChangeEventWithTimeout(t, csAdmin, 2*time.Second)
	}
}

func TestRLS_FilteredVectorSearch_Isolation(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name: "rls_vec",
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:       "emb_idx",
				Field:      "embedding",
				Dimensions: 3,
				Metric:     VectorMetricCosine,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_vec")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Tenant B has exact match [1, 0, 0]; Tenant A has slightly rotated [0.9, 0.43589, 0].
	if _, err := col.InsertBatch(
		[][]byte{[]byte("b1"), []byte("b2"), []byte("a1"), []byte("a2")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-b","embedding":[1.0,0.0,0.0]}`),
			[]byte(`{"tenant_id":"tenant-b","embedding":[0.99,0.1,0.0]}`),
			[]byte(`{"tenant_id":"tenant-a","embedding":[0.9,0.4,0.0]}`),
			[]byte(`{"tenant_id":"tenant-a","embedding":[0.8,0.6,0.0]}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	queryVec := []float32{1.0, 0.0, 0.0}
	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})

	// Missing principal fails closed across all vector entrypoints.
	if _, err := col.SearchVectorIndex(VectorIndexSearchOptions{IndexName: "emb_idx", Query: queryVec, TopK: 2}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("SearchVectorIndex(no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.SearchVectorIndexFiltered(context.Background(), VectorIndexSearchOptions{IndexName: "emb_idx", Query: queryVec, TopK: 2}, NewSortedDocIDSet([][]byte{[]byte("a1"), []byte("b1")})); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("SearchVectorIndexFiltered(no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.SearchVectorsExact(queryVec, VectorSearchOptions{Field: "embedding", Metric: VectorMetricCosine, TopK: 2}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("SearchVectorsExact(no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}

	// SearchVectorIndexFiltered with mixed allowSet (including Tenant B's closer vectors) must return ONLY Tenant A.
	resp, err := col.SearchVectorIndexFiltered(ctxA, VectorIndexSearchOptions{
		IndexName:        "emb_idx",
		Query:            queryVec,
		TopK:             4,
		IncludeDocuments: true,
	}, NewSortedDocIDSet([][]byte{[]byte("b1"), []byte("b2"), []byte("a1"), []byte("a2")}))
	if err != nil {
		t.Fatalf("SearchVectorIndexFiltered(A): %v", err)
	}
	if len(resp.Results) != 2 {
		t.Fatalf("SearchVectorIndexFiltered(A) len=%d, want 2", len(resp.Results))
	}
	for _, r := range resp.Results {
		if !strings.HasPrefix(string(r.ID), "a") {
			t.Fatalf("SearchVectorIndexFiltered(A) leaked cross-tenant vector ID=%q", r.ID)
		}
	}

	// SearchVectorIndexContext (unfiltered caller) must also return ONLY Tenant A.
	resp2, err := col.SearchVectorIndexContext(ctxA, VectorIndexSearchOptions{
		IndexName: "emb_idx",
		Query:     queryVec,
		TopK:      4,
	})
	if err != nil {
		t.Fatalf("SearchVectorIndexContext(A): %v", err)
	}
	if len(resp2.Results) != 2 {
		t.Fatalf("SearchVectorIndexContext(A) len=%d, want 2", len(resp2.Results))
	}
	for _, r := range resp2.Results {
		if !strings.HasPrefix(string(r.ID), "a") {
			t.Fatalf("SearchVectorIndexContext(A) leaked cross-tenant vector ID=%q", r.ID)
		}
	}

	// SearchVectorsExactContext must return ONLY Tenant A.
	exactRes, err := col.SearchVectorsExactContext(ctxA, queryVec, VectorSearchOptions{
		Field:  "embedding",
		Metric: VectorMetricCosine,
		TopK:   4,
	})
	if err != nil {
		t.Fatalf("SearchVectorsExactContext(A): %v", err)
	}
	if len(exactRes) != 2 {
		t.Fatalf("SearchVectorsExactContext(A) len=%d, want 2", len(exactRes))
	}
	for _, r := range exactRes {
		if !strings.HasPrefix(string(r.DocumentID), "a") {
			t.Fatalf("SearchVectorsExactContext(A) leaked cross-tenant vector ID=%q", r.DocumentID)
		}
	}
}

func TestRLS_TextSearch_Isolation(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name: "rls_text",
		TextIndexes: []TextIndexDefinition{
			{
				Name:   "body_idx",
				Fields: []TextIndexField{{Field: "body", Weight: 1}},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_text")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("b1"), []byte("b2"), []byte("a1")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-b","body":"confidential merger alpha beta"}`),
			[]byte(`{"tenant_id":"tenant-b","body":"confidential merger alpha"}`),
			[]byte(`{"tenant_id":"tenant-a","body":"confidential alpha report"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	if _, err := col.SearchText(TextSearchOptions{IndexName: "body_idx", Query: "confidential alpha", TopK: 5}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("SearchText(no ctx) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.SearchTextContext(context.Background(), TextSearchOptions{IndexName: "body_idx", Query: "confidential alpha", TopK: 5}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("SearchTextContext(no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	resp, err := col.SearchTextContext(ctxA, TextSearchOptions{IndexName: "body_idx", Query: "confidential alpha", TopK: 5})
	if err != nil {
		t.Fatalf("SearchTextContext(A): %v", err)
	}
	if len(resp.Results) != 1 || string(resp.Results[0].DocumentID) != "a1" {
		t.Fatalf("SearchTextContext(A) got=%+v, want only a1", resp.Results)
	}
}

func TestRLS_ColumnAggregateMetadataGuard(t *testing.T) {
	// 1. Direct unit test of prepareColumnAggregateMetadataRunner guard.
	if _, err := prepareColumnAggregateMetadataRunner(columnPhysicalScanSnapshotView{rlsEnforced: true}, ColumnPhysicalQueryRequest{
		Kind:                  ColumnPhysicalQueryGroupCount,
		GroupColumn:           "category",
		AggregateMetadataName: "cat_count",
	}, &columnPhysicalAssetReadCache{}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("prepareColumnAggregateMetadataRunner(rlsEnforced) err=%v, want ErrColumnQueryPlanUnsupported", err)
	}

	// 2. End-to-end test on a typed_column_part collection with QueryColumnMetadataAggregates & RunColumnAnalyticalQuery.
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open durable backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = cleanupDB()
	})
	var meta CollectionMeta
	if err := json.Unmarshal([]byte(`{
		"name": "rls_col_meta",
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part"},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part"},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`), &meta); err != nil {
		t.Fatalf("unmarshal collection meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_col_meta")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a1"), []byte("b1"), []byte("b2")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-a","category":"books","amount":10}`),
			[]byte(`{"tenant_id":"tenant-b","category":"books","amount":1000}`),
			[]byte(`{"tenant_id":"tenant-b","category":"games","amount":2000}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxAdmin := WithPrincipal(context.Background(), Principal{AllowBypass: true})

	// Missing principal fails closed.
	if _, err := col.QueryColumnMetadataAggregates(context.Background(), []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("QueryColumnMetadataAggregates(no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}
	// Non-bypass principal must be blocked from metadata-direct global aggregate shortcut.
	if _, err := col.QueryColumnMetadataAggregates(ctxA, []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("QueryColumnMetadataAggregates(tenant-a) err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
	// RunColumnAnalyticalQuery with AggregateMetadataName or missing tenant predicate must fail with ErrColumnQueryPlanUnsupported.
	if _, err := col.RunColumnAnalyticalQuery(ctxA, ColumnPhysicalQueryRequest{
		Kind:                  ColumnPhysicalQueryGroupCount,
		GroupColumn:           "category",
		AggregateMetadataName: "cat_count",
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("RunColumnAnalyticalQuery(metadata, tenant-a) err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
	if _, err := col.RunColumnAnalyticalQuery(ctxA, ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "category",
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("RunColumnAnalyticalQuery(no tenant pred, tenant-a) err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
	// Admin bypass is permitted (returns either result or unsupported if parts aren't built, never ErrRLSMissingPrincipal).
	if _, err := col.QueryColumnMetadataAggregates(ctxAdmin, []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}}); errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("QueryColumnMetadataAggregates(admin) got ErrRLSMissingPrincipal")
	}
}

func TestRLS_ConcurrentRace(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	col := mustCreateAndOpenCollection(t, mgr, "rls_race")
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant-b"})

	for i := 0; i < 20; i++ {
		if _, err := col.InsertContext(ctxA, []byte(fmt.Sprintf("a-%d", i)), []byte(fmt.Sprintf(`{"tenant_id":"tenant-a","i":%d}`, i))); err != nil {
			t.Fatalf("seed A: %v", err)
		}
		if _, err := col.InsertContext(ctxB, []byte(fmt.Sprintf("b-%d", i)), []byte(fmt.Sprintf(`{"tenant_id":"tenant-b","i":%d}`, i))); err != nil {
			t.Fatalf("seed B: %v", err)
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			myCtx := ctxA
			myPrefix := "a-"
			otherPrefix := "b-"
			myTenant := "tenant-a"
			if gid%2 == 1 {
				myCtx = ctxB
				myPrefix = "b-"
				otherPrefix = "a-"
				myTenant = "tenant-b"
			}
			for i := 0; i < 20; i++ {
				if doc, err := col.GetContext(myCtx, []byte(fmt.Sprintf("%s%d", myPrefix, i))); err != nil || !bytes.Contains(doc, []byte(myTenant)) {
					errCh <- fmt.Errorf("own get failed: doc=%q err=%v", doc, err)
					return
				}
				if doc, err := col.GetContext(myCtx, []byte(fmt.Sprintf("%s%d", otherPrefix, i))); !errors.Is(err, ErrNotFound) {
					errCh <- fmt.Errorf("cross-tenant leak: doc=%q err=%v", doc, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkRLS_DisabledVsEnabled(b *testing.B) {
	b.Run("Get_Disabled", func(b *testing.B) {
		_, mgr := openRLSTestManager(b)
		col := mustCreateAndOpenCollection(b, mgr, "bench_get_disabled")
		if _, err := col.Insert([]byte("k1"), []byte(`{"tenant_id":"tenant-a","payload":"hello-world"}`)); err != nil {
			b.Fatalf("Insert: %v", err)
		}
		id := []byte("k1")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := col.Get(id); err != nil {
				b.Fatalf("Get: %v", err)
			}
		}
	})

	b.Run("Get_Enabled", func(b *testing.B) {
		_, mgr := openRLSTestManager(b)
		col := mustCreateAndOpenCollection(b, mgr, "bench_get_enabled")
		if _, err := col.Insert([]byte("k1"), []byte(`{"tenant_id":"tenant-a","payload":"hello-world"}`)); err != nil {
			b.Fatalf("Insert: %v", err)
		}
		col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
		ctx := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
		id := []byte("k1")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := col.GetContext(ctx, id); err != nil {
				b.Fatalf("GetContext: %v", err)
			}
		}
	})

	b.Run("Insert_Disabled", func(b *testing.B) {
		_, mgr := openRLSTestManager(b)
		col := mustCreateAndOpenCollection(b, mgr, "bench_ins_disabled")
		doc := []byte(`{"tenant_id":"tenant-a","payload":"hello-world"}`)
		ids := make([][]byte, 1024)
		for i := range ids {
			ids[i] = []byte(fmt.Sprintf("k-%06d", i))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			id := []byte(fmt.Sprintf("k-%08d", i))
			if _, err := col.Insert(id, doc); err != nil {
				b.Fatalf("Insert: %v", err)
			}
		}
	})

	b.Run("Insert_Enabled", func(b *testing.B) {
		_, mgr := openRLSTestManager(b)
		col := mustCreateAndOpenCollection(b, mgr, "bench_ins_enabled")
		col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
		ctx := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
		doc := []byte(`{"tenant_id":"tenant-a","payload":"hello-world"}`)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			id := []byte(fmt.Sprintf("k-%08d", i))
			if _, err := col.InsertContext(ctx, id, doc); err != nil {
				b.Fatalf("InsertContext: %v", err)
			}
		}
	})
}

func TestRLS_CountDocumentsAndDistinct(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name: "rls_count_distinct",
		Indexes: []IndexDefinition{
			{Name: "category_idx", Field: "category"},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_count_distinct")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a1"), []byte("a2"), []byte("b1"), []byte("b2"), []byte("b3")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-a","category":"books","tag":"public"}`),
			[]byte(`{"tenant_id":"tenant-a","category":"music","tag":"public"}`),
			[]byte(`{"tenant_id":"tenant-b","category":"books","tag":"secret-b"}`),
			[]byte(`{"tenant_id":"tenant-b","category":"games","tag":"secret-b"}`),
			[]byte(`{"tenant_id":"tenant-b","category":"tools","tag":"vip-b"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant-b"})
	ctxAdmin := WithPrincipal(context.Background(), Principal{AllowBypass: true})

	indexedFilter := DocumentFilter{
		Predicates: []FieldPredicate{{Field: "category", Op: FilterOpEq, Value: FieldString("books")}},
	}
	orFilter := DocumentFilter{
		Or: []DocumentFilter{
			{Predicates: []FieldPredicate{{Field: "category", Op: FilterOpEq, Value: FieldString("books")}}},
			{Predicates: []FieldPredicate{{Field: "category", Op: FilterOpEq, Value: FieldString("games")}}},
		},
	}

	// Missing principal fails closed on CountDocuments (empty & non-empty) and Distinct.
	if _, err := col.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("CountDocuments(empty, no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.CountDocuments(context.Background(), indexedFilter, CountOptions{}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("CountDocuments(filtered, no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.Distinct(context.Background(), "category", DocumentFilter{}, DistinctOptions{}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("Distinct(empty, no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.Distinct(context.Background(), "tag", indexedFilter, DistinctOptions{}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("Distinct(filtered, no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}

	// Empty filter CountDocuments must NOT use global unfiltered count.
	cntA, err := col.CountDocuments(ctxA, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(A, empty): %v", err)
	}
	if cntA.Count != 2 {
		t.Fatalf("CountDocuments(A, empty) = %d, want 2", cntA.Count)
	}
	cntB, err := col.CountDocuments(ctxB, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(B, empty): %v", err)
	}
	if cntB.Count != 3 {
		t.Fatalf("CountDocuments(B, empty) = %d, want 3", cntB.Count)
	}
	cntAdmin, err := col.CountDocuments(ctxAdmin, DocumentFilter{}, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(admin, empty): %v", err)
	}
	if cntAdmin.Count != 5 {
		t.Fatalf("CountDocuments(admin, empty) = %d, want 5", cntAdmin.Count)
	}

	// Covering-eligible indexed filter and OR-union filter must only count caller's tenant.
	cntAIdx, err := col.CountDocuments(ctxA, indexedFilter, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(A, indexed): %v", err)
	}
	if cntAIdx.Count != 1 {
		t.Fatalf("CountDocuments(A, category=books) = %d, want 1", cntAIdx.Count)
	}
	cntAOr, err := col.CountDocuments(ctxA, orFilter, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(A, or): %v", err)
	}
	if cntAOr.Count != 1 {
		t.Fatalf("CountDocuments(A, books|games) = %d, want 1", cntAOr.Count)
	}
	cntBOr, err := col.CountDocuments(ctxB, orFilter, CountOptions{})
	if err != nil {
		t.Fatalf("CountDocuments(B, or): %v", err)
	}
	if cntBOr.Count != 2 {
		t.Fatalf("CountDocuments(B, books|games) = %d, want 2", cntBOr.Count)
	}

	// Distinct on indexed field (covering-eligible) and unindexed field must only return caller's values.
	distACat, err := col.Distinct(ctxA, "category", DocumentFilter{}, DistinctOptions{})
	if err != nil {
		t.Fatalf("Distinct(A, category): %v", err)
	}
	if len(distACat.Values) != 2 {
		t.Fatalf("Distinct(A, category) len=%d (%+v), want 2", len(distACat.Values), distACat.Values)
	}
	for _, v := range distACat.Values {
		if v.Str != "books" && v.Str != "music" {
			t.Fatalf("Distinct(A, category) leaked cross-tenant value %q", v.Str)
		}
	}

	distATag, err := col.Distinct(ctxA, "tag", DocumentFilter{}, DistinctOptions{})
	if err != nil {
		t.Fatalf("Distinct(A, tag): %v", err)
	}
	if len(distATag.Values) != 1 || distATag.Values[0].Str != "public" {
		t.Fatalf("Distinct(A, tag) = %+v, want [public]", distATag.Values)
	}

	distAFilteredTag, err := col.Distinct(ctxA, "tag", indexedFilter, DistinctOptions{})
	if err != nil {
		t.Fatalf("Distinct(A, tag, category=books): %v", err)
	}
	if len(distAFilteredTag.Values) != 1 || distAFilteredTag.Values[0].Str != "public" {
		t.Fatalf("Distinct(A, tag, category=books) = %+v, want [public]", distAFilteredTag.Values)
	}
}

func TestRLS_HybridSearchDebugIncludeCandidates(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name: "rls_hybrid_candidates",
		TextIndexes: []TextIndexDefinition{
			{
				Name:   "body_idx",
				Fields: []TextIndexField{{Field: "body", Weight: 1}},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:       "emb_idx",
				Field:      "embedding",
				Dimensions: 3,
				Metric:     VectorMetricCosine,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_hybrid_candidates")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("b1"), []byte("b2"), []byte("a1")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-b","body":"quantum fusion blueprint","embedding":[1.0,0.0,0.0]}`),
			[]byte(`{"tenant_id":"tenant-b","body":"quantum fusion notes","embedding":[0.98,0.1,0.0]}`),
			[]byte(`{"tenant_id":"tenant-a","body":"quantum fusion summary","embedding":[0.85,0.5,0.0]}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxAdmin := WithPrincipal(context.Background(), Principal{AllowBypass: true})

	respA, err := col.SearchHybrid(HybridSearchOptions{
		Context: ctxA,
		TopK:    5,
		Text: &HybridTextQuery{
			IndexName: "body_idx",
			Query:     "quantum fusion",
		},
		Vector: &HybridVectorQuery{
			IndexName: "emb_idx",
			Query:     []float32{1.0, 0.0, 0.0},
		},
		Debug: HybridSearchDebugOptions{
			IncludeCandidates: true,
		},
	})
	if err != nil {
		t.Fatalf("SearchHybrid(A): %v", err)
	}
	if len(respA.Results) != 1 || string(respA.Results[0].ID) != "a1" {
		t.Fatalf("SearchHybrid(A) results=%+v, want only a1", respA.Results)
	}
	if len(respA.Candidates) == 0 {
		t.Fatalf("SearchHybrid(A) expected non-empty debug candidates for tenant-a")
	}
	for _, cand := range respA.Candidates {
		if !strings.HasPrefix(string(cand.ID), "a") {
			t.Fatalf("SearchHybrid(A) Debug.IncludeCandidates leaked cross-tenant candidate ID=%q", cand.ID)
		}
	}

	// Bypass admin sees candidates from both tenants.
	respAdmin, err := col.SearchHybrid(HybridSearchOptions{
		Context: ctxAdmin,
		TopK:    5,
		Text: &HybridTextQuery{
			IndexName: "body_idx",
			Query:     "quantum fusion",
		},
		Vector: &HybridVectorQuery{
			IndexName: "emb_idx",
			Query:     []float32{1.0, 0.0, 0.0},
		},
		Debug: HybridSearchDebugOptions{
			IncludeCandidates: true,
		},
	})
	if err != nil {
		t.Fatalf("SearchHybrid(admin): %v", err)
	}
	if len(respAdmin.Results) != 3 {
		t.Fatalf("SearchHybrid(admin) results len=%d, want 3", len(respAdmin.Results))
	}
}

func TestRLS_ChangeStreamPriorDocumentScrubbedOnCrossTenantMove(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	col := mustCreateAndOpenCollection(t, mgr, "rls_cs_prior")
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant-b"})
	ctxAdmin := WithPrincipal(context.Background(), Principal{AllowBypass: true})

	// Open an admin watcher first so change stream history is active before insert.
	adminStream, err := mgr.Watch(ctxAdmin, WatchOptions{Collection: "rls_cs_prior", FullDocument: "updateLookup"})
	if err != nil {
		t.Fatalf("Watch(admin): %v", err)
	}
	defer func() { _ = adminStream.Close() }()

	if _, err := col.InsertContext(ctxA, []byte("doc1"), []byte(`{"tenant_id":"tenant-a","secret":"tenant-a-only"}`)); err != nil {
		t.Fatalf("InsertContext(A): %v", err)
	}
	readCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	insertEv, err := adminStream.Next(readCtx)
	if err != nil {
		t.Fatalf("adminStream.Next(insert): %v", err)
	}
	resumeBeforeMove := insertEv.Token

	// Open live watcher for tenant-b.
	streamB, err := mgr.Watch(ctxB, WatchOptions{Collection: "rls_cs_prior", FullDocument: "updateLookup"})
	if err != nil {
		t.Fatalf("Watch(B): %v", err)
	}
	defer func() { _ = streamB.Close() }()

	// Bypass admin moves doc1 from tenant-a to tenant-b.
	if _, _, err := col.UpdateContext(ctxAdmin, []byte("doc1"), func(_ []byte) ([]byte, bool, error) {
		return []byte(`{"tenant_id":"tenant-b","secret":"tenant-b-new"}`), true, nil
	}); err != nil {
		t.Fatalf("UpdateContext(admin move A->B): %v", err)
	}

	// 1. Live watcher for tenant-b receives the update, but PriorDocument MUST be nil.
	liveEvB, err := streamB.Next(readCtx)
	if err != nil {
		t.Fatalf("streamB.Next(update): %v", err)
	}
	if liveEvB.OperationType != ChangeOpUpdate {
		t.Fatalf("liveEvB.OperationType=%q, want update", liveEvB.OperationType)
	}
	if len(liveEvB.PriorDocument) != 0 {
		t.Fatalf("liveEvB.PriorDocument leaked tenant-a doc: %s", string(liveEvB.PriorDocument))
	}
	if !strings.Contains(string(liveEvB.UpdatedDocument), `"tenant-b"`) {
		t.Fatalf("liveEvB.UpdatedDocument=%s, want tenant-b doc", string(liveEvB.UpdatedDocument))
	}

	// 2. Replay watcher for tenant-b from pre-move resume token ALSO scrubs PriorDocument.
	replayB, err := mgr.Watch(ctxB, WatchOptions{
		Collection:   "rls_cs_prior",
		FullDocument: "updateLookup",
		ResumeAfter:  &resumeBeforeMove,
	})
	if err != nil {
		t.Fatalf("Watch(B replay): %v", err)
	}
	defer func() { _ = replayB.Close() }()

	replayEvB, err := replayB.Next(readCtx)
	if err != nil {
		t.Fatalf("replayB.Next(update): %v", err)
	}
	if len(replayEvB.PriorDocument) != 0 {
		t.Fatalf("replayEvB.PriorDocument leaked tenant-a doc: %s", string(replayEvB.PriorDocument))
	}

	// 3. Bypass admin replay watcher still sees the original PriorDocument (history intact).
	adminReplay, err := mgr.Watch(ctxAdmin, WatchOptions{
		Collection:   "rls_cs_prior",
		FullDocument: "updateLookup",
		ResumeAfter:  &resumeBeforeMove,
	})
	if err != nil {
		t.Fatalf("Watch(admin replay): %v", err)
	}
	defer func() { _ = adminReplay.Close() }()

	adminEv, err := adminReplay.Next(readCtx)
	if err != nil {
		t.Fatalf("adminReplay.Next(update): %v", err)
	}
	if !strings.Contains(string(adminEv.PriorDocument), `"tenant-a-only"`) {
		t.Fatalf("adminReplay PriorDocument=%q, want tenant-a-only preserved for bypass admin", string(adminEv.PriorDocument))
	}
}

func TestRLS_TemplateV1CRUD(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name: "rls_template_v1",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_template_v1")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant-b"})

	// Encode TD1I template-v1 envelopes (required by DocumentFormatTemplateV1 collections).
	td1iA1, err := EncodeTemplateV1DocumentJSON([]byte(`{"tenant_id":"tenant-a","val":1}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON(A1): %v", err)
	}
	td1iA2, err := EncodeTemplateV1DocumentJSON([]byte(`{"tenant_id":"tenant-a","val":2}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON(A2): %v", err)
	}
	td1iB, err := EncodeTemplateV1DocumentJSON([]byte(`{"tenant_id":"tenant-b","val":99}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON(B): %v", err)
	}

	// InsertContext fails closed without principal and denies cross-tenant TD1I writes.
	if _, err := col.InsertContext(context.Background(), []byte("a1"), td1iA1); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("InsertContext(no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.InsertContext(ctxA, []byte("bad1"), td1iB); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("InsertContext(A writing B TD1I) err=%v, want ErrRLSDenied", err)
	}
	if _, err := col.InsertContext(ctxA, []byte("a1"), td1iA1); err != nil {
		t.Fatalf("InsertContext(A1 TD1I): %v", err)
	}
	if _, err := col.InsertContext(ctxA, []byte("a2"), td1iA2); err != nil {
		t.Fatalf("InsertContext(A2 TD1I): %v", err)
	}
	if _, err := col.InsertContext(ctxB, []byte("b1"), td1iB); err != nil {
		t.Fatalf("InsertContext(B TD1I): %v", err)
	}

	// GetContext & GetIntoWithFormatContext: owning tenant succeeds, cross-tenant fails closed.
	gotA, err := col.GetContext(ctxA, []byte("a1"))
	if err != nil {
		t.Fatalf("GetContext(A, a1): %v", err)
	}
	matJSON, err := col.StoredDocumentJSON(gotA)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(a1): %v", err)
	}
	if !strings.Contains(string(matJSON), `"tenant-a"`) {
		t.Fatalf("GetContext(A, a1) materialized=%s, want tenant-a", string(matJSON))
	}
	if _, err := col.GetContext(ctxB, []byte("a1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetContext(B, a1) err=%v, want ErrNotFound", err)
	}
	if _, _, found, err := col.GetIntoWithFormatContext(ctxB, []byte("a1"), nil); err != nil || found {
		t.Fatalf("GetIntoWithFormatContext(B, a1) found=%v err=%v, want false/nil", found, err)
	}
	if _, fmtID, found, err := col.GetIntoWithFormatContext(ctxA, []byte("a2"), nil); err != nil || !found || fmtID != DocumentFormatTemplateV1 {
		t.Fatalf("GetIntoWithFormatContext(A, a2) fmt=%q found=%v err=%v, want template_v1/true/nil", fmtID, found, err)
	}

	// CountDocuments & Distinct on template-v1 collection under RLS.
	cntA, err := col.CountDocuments(ctxA, DocumentFilter{}, CountOptions{})
	if err != nil || cntA.Count != 2 {
		t.Fatalf("CountDocuments(A, template_v1) = %+v err=%v, want 2", cntA, err)
	}

	// UpdateContext: cross-tenant concealed (false/false/nil), tenant-reassignment denied, own-tenant update succeeds.
	if matched, modified, err := col.UpdateContext(ctxB, []byte("a1"), func(_ []byte) ([]byte, bool, error) {
		return []byte(`{"tenant_id":"tenant-b","val":999}`), true, nil
	}); err != nil || matched || modified {
		t.Fatalf("UpdateContext(B on a1) matched=%v modified=%v err=%v, want false/false/nil", matched, modified, err)
	}
	if _, _, err := col.UpdateContext(ctxA, []byte("a1"), func(_ []byte) ([]byte, bool, error) {
		return td1iB, true, nil
	}); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("UpdateContext(A reassigning to B) err=%v, want ErrRLSDenied", err)
	}
	updatedTD1I, err := EncodeTemplateV1DocumentJSON([]byte(`{"tenant_id":"tenant-a","val":42}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON(updated): %v", err)
	}
	matched, modified, err := col.UpdateContext(ctxA, []byte("a1"), func(_ []byte) ([]byte, bool, error) {
		return updatedTD1I, true, nil
	})
	if err != nil || !matched || !modified {
		t.Fatalf("UpdateContext(A on a1) matched=%v modified=%v err=%v, want true/true/nil", matched, modified, err)
	}

	// DeleteDocumentContext: cross-tenant concealed (false/nil), owning tenant succeeds.
	if deleted, err := col.DeleteDocumentContext(ctxB, []byte("a1")); err != nil || deleted {
		t.Fatalf("DeleteDocumentContext(B on a1) deleted=%v err=%v, want false/nil", deleted, err)
	}
	if err := col.DeleteContext(ctxA, []byte("a1")); err != nil {
		t.Fatalf("DeleteContext(A on a1): %v", err)
	}
	if _, err := col.GetContext(ctxA, []byte("a1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetContext(A, deleted a1) err=%v, want ErrNotFound", err)
	}
}

func TestRLS_ColumnPhysicalQueryFailClosed(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open durable backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = cleanupDB()
	})
	var meta CollectionMeta
	if err := json.Unmarshal([]byte(`{
		"name": "rls_phys_fc",
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part"},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part"},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`), &meta); err != nil {
		t.Fatalf("unmarshal collection meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_phys_fc")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a1"), []byte("b1")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-a","category":"books","amount":10}`),
			[]byte(`{"tenant_id":"tenant-b","category":"games","amount":200}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	req := ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "category",
	}
	if _, err := col.RunColumnPhysicalQuery(req); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("RunColumnPhysicalQuery(RLS) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.PrepareColumnPhysicalQuery(req); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("PrepareColumnPhysicalQuery(RLS) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.RunColumnPhysicalQueryParallel(req, 2); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("RunColumnPhysicalQueryParallel(RLS) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.PrepareQueryReadyColumnPhysicalQuery(QueryReadyColumnGenerationFiles{}, req); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("PrepareQueryReadyColumnPhysicalQuery(RLS) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.RunQueryReadyColumnPhysicalQuery(QueryReadyColumnGenerationFiles{}, req); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("RunQueryReadyColumnPhysicalQuery(RLS) err=%v, want ErrRLSMissingPrincipal", err)
	}
	int64ScanReq := TypedColumnInt64PredicateScanRequest{
		Column: "amount",
		Kind:   TypedColumnInt64PredicateAll,
	}
	if _, err := col.RunTypedColumnInt64PredicateScan(int64ScanReq); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("RunTypedColumnInt64PredicateScan(RLS) err=%v, want ErrRLSMissingPrincipal", err)
	}
	int64AggReq := TypedColumnInt64PredicateAggregateRequest{
		Column: "amount",
		Kind:   TypedColumnInt64PredicateAll,
	}
	if _, err := col.RunTypedColumnInt64PredicateAggregate(int64AggReq); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("RunTypedColumnInt64PredicateAggregate(RLS) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.PrepareTypedColumnInt64PredicateAggregate(int64AggReq); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("PrepareTypedColumnInt64PredicateAggregate(RLS) err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"category"}, ColumnarBatchScanOptions{}, func(_ int, _ *ProjectedColumnBatch) error {
		return nil
	}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("ScanProjectedColumnsParallel(RLS, no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}

	// Non-bypass principal must fail closed (ErrColumnQueryPlanUnsupported) and never invoke callback.
	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	projectedInvoked := false
	if _, err := col.ScanProjectedColumnsParallel(ctxA, []string{"category"}, ColumnarBatchScanOptions{}, func(_ int, _ *ProjectedColumnBatch) error {
		projectedInvoked = true
		return nil
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("ScanProjectedColumnsParallel(RLS, tenant-a) err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
	if projectedInvoked {
		t.Fatalf("ScanProjectedColumnsParallel(RLS, tenant-a) invoked callback for non-bypass principal")
	}

	// Bypass admin can still run ScanProjectedColumnsParallel.
	ctxBypass := WithPrincipal(context.Background(), Principal{TenantID: "admin", AllowBypass: true})
	var bypassRows int
	if _, err := col.ScanProjectedColumnsParallel(ctxBypass, []string{"category"}, ColumnarBatchScanOptions{}, func(_ int, batch *ProjectedColumnBatch) error {
		bypassRows += batch.Rows
		return nil
	}); err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(RLS, bypass): %v", err)
	}
	if bypassRows != 2 {
		t.Fatalf("ScanProjectedColumnsParallel(RLS, bypass) rows=%d, want 2", bypassRows)
	}

	// Context-aware RunColumnAnalyticalQuery with tenant predicate continues to work.
	res, err := col.RunColumnAnalyticalQuery(ctxA, ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "category",
		Predicates: []ColumnPhysicalQueryPredicate{{
			Column: "tenant_id",
			Kind:   ColumnPhysicalQueryPredicateEqual,
			Value:  "tenant-a",
		}},
	})
	if err != nil {
		t.Fatalf("RunColumnAnalyticalQuery(ctxA): %v", err)
	}
	if len(res.Groups) != 1 || res.Groups[0].Key != "books" || res.Groups[0].Count != 1 {
		t.Fatalf("RunColumnAnalyticalQuery(ctxA) got=%+v, want [{Key:books Count:1}]", res.Groups)
	}
}

func TestRLS_DeleteBatchAtomicOnPredicateFailure(t *testing.T) {
	errBoom := errors.New("boom predicate failure on doc2")
	_, mgr := openRLSTestManager(t)
	col := mustCreateAndOpenCollection(t, mgr, "rls_del_atomic")
	if _, err := col.Insert([]byte("d1"), []byte(`{"tenant_id":"tenant-a","tag":"ok"}`)); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}
	if _, err := col.Insert([]byte("d2"), []byte(`{"tenant_id":"tenant-a","tag":"fail"}`)); err != nil {
		t.Fatalf("Insert d2: %v", err)
	}

	// Subtest 1: ReadPredicate succeeds on d1 and errors on d2 (single-pass atomic check).
	var calls int
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, _ Principal, doc []byte) (bool, error) {
			calls++
			if strings.Contains(string(doc), `"fail"`) {
				return false, errBoom
			}
			return true, nil
		},
	})
	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	deleted, err := col.DeleteBatchContext(ctxA, [][]byte{[]byte("d1"), []byte("d2")})
	if !errors.Is(err, errBoom) {
		t.Fatalf("DeleteBatchContext(error on d2) err=%v, want %v", err, errBoom)
	}
	if deleted != 0 {
		t.Fatalf("DeleteBatchContext(error on d2) deleted=%d, want 0", deleted)
	}
	// Verify d1 still exists in storage (no partial commit).
	ctxAdmin := WithPrincipal(context.Background(), Principal{AllowBypass: true})
	if _, err := col.GetContext(ctxAdmin, []byte("d1")); err != nil {
		t.Fatalf("d1 should still exist after failed DeleteBatchContext: %v", err)
	}
	if _, err := col.GetContext(ctxAdmin, []byte("d2")); err != nil {
		t.Fatalf("d2 should still exist after failed DeleteBatchContext: %v", err)
	}

	// Subtest 2: Stateful ReadPredicate that passes the first 2 evaluations and errors on the 3rd
	// would have partially deleted d1 if DeleteBatchContext did pre-check + per-ID deletes.
	// With single atomic mutation, only 2 evaluations happen and both docs delete atomically!
	// Conversely, failing on the 2nd evaluation (d2 inside the single tx) leaves d1 intact.
	calls = 0
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, _ Principal, _ []byte) (bool, error) {
			calls++
			if calls == 2 {
				return false, errBoom
			}
			return true, nil
		},
	})
	deleted, err = col.DeleteBatchContext(ctxA, [][]byte{[]byte("d1"), []byte("d2")})
	if !errors.Is(err, errBoom) {
		t.Fatalf("DeleteBatchContext(stateful error on 2nd eval) err=%v, want %v", err, errBoom)
	}
	if deleted != 0 {
		t.Fatalf("DeleteBatchContext(stateful error on 2nd eval) deleted=%d, want 0", deleted)
	}
	if _, err := col.GetContext(ctxAdmin, []byte("d1")); err != nil {
		t.Fatalf("d1 should still exist after stateful failed DeleteBatchContext: %v", err)
	}

	// Subtest 3: ReadPredicate denies d2 (returns false, nil) after succeeding on d1.
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, _ Principal, doc []byte) (bool, error) {
			return !strings.Contains(string(doc), `"fail"`), nil
		},
	})
	deleted, err = col.DeleteBatchContext(ctxA, [][]byte{[]byte("d1"), []byte("d2")})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteBatchContext(deny d2) err=%v, want ErrNotFound", err)
	}
	if deleted != 0 {
		t.Fatalf("DeleteBatchContext(deny d2) deleted=%d, want 0", deleted)
	}
	if _, err := col.GetContext(ctxAdmin, []byte("d1")); err != nil {
		t.Fatalf("d1 should still exist after denied DeleteBatchContext: %v", err)
	}

	// Subtest 4: Both docs allowed -> atomic delete succeeds in a single pass (2 predicate calls).
	calls = 0
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, _ Principal, _ []byte) (bool, error) {
			calls++
			return true, nil
		},
	})
	deleted, err = col.DeleteBatchContext(ctxA, [][]byte{[]byte("d1"), []byte("d2")})
	if err != nil {
		t.Fatalf("DeleteBatchContext(both allowed): %v", err)
	}
	if deleted != 2 {
		t.Fatalf("DeleteBatchContext(both allowed) deleted=%d, want 2", deleted)
	}
	if calls != 2 {
		t.Fatalf("DeleteBatchContext(both allowed) evaluated ReadPredicate %d times, want 2 (single atomic pass)", calls)
	}
	if _, err := col.GetContext(ctxAdmin, []byte("d1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("d1 should be deleted, got err=%v", err)
	}
	if _, err := col.GetContext(ctxAdmin, []byte("d2")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("d2 should be deleted, got err=%v", err)
	}
}

func TestRLS_SearchTextVisibilityBeforeTopK(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name: "rls_text_topk",
		TextIndexes: []TextIndexDefinition{
			{
				Name:   "body_idx",
				Fields: []TextIndexField{{Field: "body", Weight: 1}},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_text_topk")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert 64 foreign docs with IDs sorting ahead of the 1 owned doc, all matching
	// the same term with identical BM25F score.
	ids := make([][]byte, 0, 65)
	docs := make([][]byte, 0, 65)
	for i := 0; i < 64; i++ {
		ids = append(ids, []byte(fmt.Sprintf("b%02d", i)))
		docs = append(docs, []byte(`{"tenant_id":"tenant-b","body":"confidential alpha report"}`))
	}
	ids = append(ids, []byte("z_owned"))
	docs = append(docs, []byte(`{"tenant_id":"tenant-a","body":"confidential alpha report"}`))
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	resp, err := col.SearchTextContext(ctxA, TextSearchOptions{
		IndexName: "body_idx",
		Query:     "confidential",
		TopK:      1,
	})
	if err != nil {
		t.Fatalf("SearchTextContext(A): %v", err)
	}
	if len(resp.Results) != 1 || string(resp.Results[0].DocumentID) != "z_owned" {
		t.Fatalf("SearchTextContext(A, TopK=1) got=%+v, want only z_owned", resp.Results)
	}
}

func TestRLS_PartialTenantIndexFallsBackToScan(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name: "rls_partial_idx",
		Indexes: []IndexDefinition{
			{
				Name:      "tenant_active_only",
				Field:     "tenant_id",
				ValueType: IndexValueString,
				PartialFilter: &IndexPartialFilter{
					Conditions: []IndexPartialCondition{
						{Field: "active", Op: IndexPartialOpEq, Value: true},
					},
				},
			},
		},
		TextIndexes: []TextIndexDefinition{
			{
				Name:   "body_idx",
				Fields: []TextIndexField{{Field: "body", Weight: 1}},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:       "vec_idx",
				Field:      "embedding",
				Metric:     VectorMetricCosine,
				Dimensions: 3,
				Strategy:   VectorIndexStrategyColumnGraph,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_partial_idx")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a_active"), []byte("a_inactive"), []byte("b_active")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-a","active":true,"body":"shared token","embedding":[1,0,0]}`),
			[]byte(`{"tenant_id":"tenant-a","active":false,"body":"shared token","embedding":[1,0,0]}`),
			[]byte(`{"tenant_id":"tenant-b","active":true,"body":"shared token","embedding":[1,0,0]}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})

	textResp, err := col.SearchTextContext(ctxA, TextSearchOptions{
		IndexName: "body_idx",
		Query:     "shared",
		TopK:      10,
	})
	if err != nil {
		t.Fatalf("SearchTextContext(A): %v", err)
	}
	gotText := make(map[string]bool, len(textResp.Results))
	for _, r := range textResp.Results {
		gotText[string(r.DocumentID)] = true
	}
	if len(gotText) != 2 || !gotText["a_active"] || !gotText["a_inactive"] {
		t.Fatalf("SearchTextContext(A) got=%v, want {a_active, a_inactive}", gotText)
	}

	vecResp, err := col.SearchVectorIndexContext(ctxA, VectorIndexSearchOptions{
		IndexName: "vec_idx",
		Query:     []float32{1, 0, 0},
		TopK:      10,
	})
	if err != nil {
		t.Fatalf("SearchVectorIndexContext(A): %v", err)
	}
	gotVec := make(map[string]bool, len(vecResp.Results))
	for _, r := range vecResp.Results {
		gotVec[string(r.ID)] = true
	}
	if len(gotVec) != 2 || !gotVec["a_active"] || !gotVec["a_inactive"] {
		t.Fatalf("SearchVectorIndexContext(A) got=%v, want {a_active, a_inactive}", gotVec)
	}
}

func TestRLS_HybridSearchVisibilityBeforeTopK(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name: "rls_hybrid_topk",
		TextIndexes: []TextIndexDefinition{
			{
				Name:   "body_idx",
				Fields: []TextIndexField{{Field: "body", Weight: 1}},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_hybrid_topk")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ids := make([][]byte, 0, 65)
	docs := make([][]byte, 0, 65)
	for i := 0; i < 64; i++ {
		ids = append(ids, []byte(fmt.Sprintf("b%02d", i)))
		docs = append(docs, []byte(`{"tenant_id":"tenant-b","body":"confidential alpha report"}`))
	}
	ids = append(ids, []byte("z_owned"))
	docs = append(docs, []byte(`{"tenant_id":"tenant-a","body":"confidential alpha report"}`))
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})

	resp, err := col.SearchHybrid(HybridSearchOptions{
		Context: ctxA,
		TopK:    1,
		Text: &HybridTextQuery{
			IndexName:      "body_idx",
			Query:          "confidential",
			CandidateLimit: 100,
		},
		IncludeDocuments: true,
	})
	if err != nil {
		t.Fatalf("SearchHybrid(A): %v", err)
	}
	if len(resp.Results) != 1 || string(resp.Results[0].ID) != "z_owned" {
		t.Fatalf("SearchHybrid(A, TopK=1, CandidateLimit=100) got=%+v, want only z_owned", resp.Results)
	}
}

func TestRLS_VectorFilteredSnapshotBinding(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name: "rls_vec_snap_bind",
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:       "vec_idx",
				Field:      "embedding",
				Metric:     VectorMetricCosine,
				Dimensions: 3,
				Strategy:   VectorIndexStrategyColumnGraph,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_vec_snap_bind")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-a","secret":"orig-a","embedding":[1,0,0]}`),
			[]byte(`{"tenant_id":"tenant-a","secret":"stay-a","embedding":[0,1,0]}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxAdmin := WithPrincipal(context.Background(), Principal{TenantID: "admin", AllowBypass: true})

	// Simulate a bypass admin reassigning d1 from tenant-a to tenant-b right
	// after buildRLSAllowedDocIDSet finishes on attempt 1.
	var reassigned bool
	rlsVectorAfterAllowSetTestHook = func() {
		if reassigned {
			return
		}
		reassigned = true
		if _, err := col.ReplaceContext(ctxAdmin, []byte("d1"), []byte(`{"tenant_id":"tenant-b","secret":"secret-b","embedding":[1,0,0]}`)); err != nil {
			t.Errorf("ReplaceContext(admin): %v", err)
		}
	}
	t.Cleanup(func() { rlsVectorAfterAllowSetTestHook = nil })

	allow := NewSortedDocIDSet([][]byte{[]byte("d1"), []byte("d2")})
	resp, err := col.SearchVectorIndexFiltered(ctxA, VectorIndexSearchOptions{
		IndexName:        "vec_idx",
		Query:            []float32{1, 0, 0},
		TopK:             5,
		IncludeDocuments: true,
	}, allow)
	if err != nil {
		t.Fatalf("SearchVectorIndexFiltered(A): %v", err)
	}
	for _, r := range resp.Results {
		if string(r.ID) == "d1" || bytes.Contains(r.Document, []byte("secret-b")) {
			t.Fatalf("SearchVectorIndexFiltered(A) leaked reassigned tenant-b doc: id=%q doc=%q", r.ID, r.Document)
		}
	}
	if len(resp.Results) != 1 || string(resp.Results[0].ID) != "d2" {
		t.Fatalf("SearchVectorIndexFiltered(A) got=%+v, want only d2", resp.Results)
	}
}

func TestRLS_LegacyDeleteBatchEmitsPreimage(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	col := mustCreateAndOpenCollection(t, mgr, "rls_legacy_del_batch_cs")
	if _, err := col.Insert([]byte("a1"), []byte(`{"tenant_id":"tenant-a","v":1}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant-b"})
	ctxAdmin := WithPrincipal(context.Background(), Principal{TenantID: "admin", AllowBypass: true})

	wA, err := mgr.Watch(ctxA, WatchOptions{Collection: "rls_legacy_del_batch_cs"})
	if err != nil {
		t.Fatalf("Watch(A): %v", err)
	}
	defer func() { _ = wA.Close() }()
	wB, err := mgr.Watch(ctxB, WatchOptions{Collection: "rls_legacy_del_batch_cs"})
	if err != nil {
		t.Fatalf("Watch(B): %v", err)
	}
	defer func() { _ = wB.Close() }()
	wAdmin, err := mgr.Watch(ctxAdmin, WatchOptions{Collection: "rls_legacy_del_batch_cs"})
	if err != nil {
		t.Fatalf("Watch(admin): %v", err)
	}
	defer func() { _ = wAdmin.Close() }()

	deleted, err := col.DeleteBatchContext(ctxA, [][]byte{[]byte("a1")})
	if err != nil || deleted != 1 {
		t.Fatalf("DeleteBatchContext(A): deleted=%d err=%v", deleted, err)
	}

	evA := nextChangeEventWithTimeout(t, wA, 2*time.Second)
	if evA.OperationType != ChangeOpDelete || string(evA.DocumentID) != "a1" {
		t.Fatalf("wA got op=%v id=%q, want delete a1", evA.OperationType, evA.DocumentID)
	}
	evAdmin := nextChangeEventWithTimeout(t, wAdmin, 2*time.Second)
	if evAdmin.OperationType != ChangeOpDelete || string(evAdmin.DocumentID) != "a1" {
		t.Fatalf("wAdmin got op=%v id=%q, want delete a1", evAdmin.OperationType, evAdmin.DocumentID)
	}
	if evB, ok, err := wB.TryNext(); err != nil || ok {
		t.Fatalf("wB leaked tenant-a delete event: ok=%v ev=%+v err=%v", ok, evB, err)
	}
}

func TestRLS_DeletePointerBackedEmitsPreimage(t *testing.T) {
	database, err := backenddb.Open(backenddb.Options{
		Dir:        t.TempDir(),
		Durability: backenddb.DurabilityWALOnRelaxed,
		ValueLog: backenddb.ValueLogOptions{
			ForcePointers: true,
		},
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(database)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = database.Close()
	})

	col := mustCreateAndOpenCollection(t, mgr, "rls_ptr_del_cs")
	if _, err := col.Insert([]byte("a1"), []byte(`{"tenant_id":"tenant-a","payload":"pointer-backed-document"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant-b"})
	ctxAdmin := WithPrincipal(context.Background(), Principal{TenantID: "admin", AllowBypass: true})

	wA, err := mgr.Watch(ctxA, WatchOptions{Collection: "rls_ptr_del_cs"})
	if err != nil {
		t.Fatalf("Watch(A): %v", err)
	}
	defer func() { _ = wA.Close() }()
	wB, err := mgr.Watch(ctxB, WatchOptions{Collection: "rls_ptr_del_cs"})
	if err != nil {
		t.Fatalf("Watch(B): %v", err)
	}
	defer func() { _ = wB.Close() }()
	wAdmin, err := mgr.Watch(ctxAdmin, WatchOptions{Collection: "rls_ptr_del_cs"})
	if err != nil {
		t.Fatalf("Watch(admin): %v", err)
	}
	defer func() { _ = wAdmin.Close() }()

	if err := col.DeleteContext(ctxA, []byte("a1")); err != nil {
		t.Fatalf("DeleteContext(A): %v", err)
	}

	evA := nextChangeEventWithTimeout(t, wA, 2*time.Second)
	if evA.OperationType != ChangeOpDelete || string(evA.DocumentID) != "a1" {
		t.Fatalf("wA got op=%v id=%q, want delete a1", evA.OperationType, evA.DocumentID)
	}
	evAdmin := nextChangeEventWithTimeout(t, wAdmin, 2*time.Second)
	if evAdmin.OperationType != ChangeOpDelete || string(evAdmin.DocumentID) != "a1" {
		t.Fatalf("wAdmin got op=%v id=%q, want delete a1", evAdmin.OperationType, evAdmin.DocumentID)
	}
	if evB, ok, err := wB.TryNext(); err != nil || ok {
		t.Fatalf("wB leaked tenant-a pointer-backed delete event: ok=%v ev=%+v err=%v", ok, evB, err)
	}
}

func TestRLS_IndexRangeWireAndRowSchemaFailClosed(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	rowMeta := &CollectionMeta{
		Name: "rls_row_schema_guard",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{
				Columns: []RowColumnDef{
					{Name: "tenant_id", Type: RowColString},
					{Name: "status", Type: RowColString},
				},
			},
		},
		Indexes: []IndexDefinition{
			{Name: "status_idx", Field: "status"},
		},
	}
	if _, err := mgr.CreateCollection(rowMeta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_row_schema_guard")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("a1")},
		[][]RowValue{{RowString("tenant-a"), RowString("open")}},
	); err != nil {
		t.Fatalf("InsertRowBatch setup: %v", err)
	}

	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	if _, _, err := col.FindDocumentsByIndexRange("status_idx", IndexRangeOptions{Limit: 10}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("FindDocumentsByIndexRange err=%v, want ErrRLSMissingPrincipal", err)
	}
	if err := col.NativewireInsertBatchNoResultIDs(
		[][]byte{[]byte("b1")},
		[][]byte{[]byte(`{"tenant_id":"tenant-b","status":"open"}`)},
		false,
	); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("NativewireInsertBatchNoResultIDs err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.InsertRowBatch(
		[][]byte{[]byte("b2")},
		[][]RowValue{{RowString("tenant-b"), RowString("open")}},
	); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("InsertRowBatch err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, _, err := col.GetRow([]byte("a1"), nil); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("GetRow err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, _, err := col.PatchRow([]byte("a1"), []RowFieldPatch{
		{Column: "tenant_id", Value: RowString("tenant-b")},
	}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("PatchRow err=%v, want ErrRLSMissingPrincipal", err)
	}
}

func TestRLS_QueryRowsWithIndexes_AndMultikeyCovering(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	meta := &CollectionMeta{
		Name: "rls_idx_rows_and_multikey",
		Options: CollectionOptions{
			AllowArrayValuesInIndex: true,
		},
		Indexes: []IndexDefinition{
			{Name: "cat_idx", Field: "category", ValueType: IndexValueBSONOrderedV2},
			{
				Name:      "tenant_secret_mk",
				ValueType: IndexValueBSONOrderedV2,
				MultiKey:  true,
				Components: []IndexComponent{
					{Field: "tenant_id", Direction: 1},
					{Field: "secret", Direction: 1},
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_idx_rows_and_multikey")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("b1"), []byte("a1"), []byte("mk1")},
		[][]byte{
			[]byte(`{"tenant_id":"tenant-b","category":"ops","secret":"b-only-secret"}`),
			[]byte(`{"tenant_id":"tenant-a","category":"ops","secret":"a-only-secret"}`),
			[]byte(`{"tenant_id":["tenant-a","tenant-b"],"category":"ops","secret":"array-tenant-secret"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	req := IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{
			{IndexName: "cat_idx", Op: IndexedPredicateEq, Value: "ops"},
		},
		ProjectFields: []string{"secret"},
		Limit:         1,
	}
	// Unauthenticated Collection.QueryRowsWithIndexes must fail closed.
	if _, err := col.QueryRowsWithIndexes(context.Background(), req); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("Collection.QueryRowsWithIndexes(no principal) err=%v, want ErrRLSMissingPrincipal", err)
	}

	// Authenticated Collection.QueryRowsWithIndexes must return only tenant-a's row even with Limit=1.
	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	res, err := col.QueryRowsWithIndexes(ctxA, req)
	if err != nil {
		t.Fatalf("Collection.QueryRowsWithIndexes(A): %v", err)
	}
	if len(res.Rows) != 1 || string(res.Rows[0].ID) != "a1" {
		t.Fatalf("Collection.QueryRowsWithIndexes(A) got=%+v, want only a1", res.Rows)
	}

	// CollectionReadView.QueryRowsWithIndexes must enforce view RLS as well.
	viewA, err := col.OpenCollectionReadViewContext(ctxA)
	if err != nil {
		t.Fatalf("OpenCollectionReadViewContext(A): %v", err)
	}
	defer func() { _ = viewA.Close() }()
	vRes, err := viewA.QueryRowsWithIndexes(context.Background(), req)
	if err != nil {
		t.Fatalf("CollectionReadView.QueryRowsWithIndexes(A): %v", err)
	}
	if len(vRes.Rows) != 1 || string(vRes.Rows[0].ID) != "a1" {
		t.Fatalf("CollectionReadView.QueryRowsWithIndexes(A) got=%+v, want only a1", vRes.Rows)
	}

	// Covering index distinct on a multikey (tenant_id, secret) index must be rejected fail-closed.
	if _, err := col.RunCoveringIndexQuery(ctxA, CoveringIndexQueryRequest{
		IndexName:       "tenant_secret_mk",
		Kind:            CoveringIndexQueryDistinct,
		Prefix:          []any{"tenant-a"},
		TargetComponent: 1,
	}); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("RunCoveringIndexQuery(multikey distinct) err=%v, want ErrRLSDenied", err)
	}

	// Ordered / paginated QueryRowsWithIndexes without ResidualFilter must also enforce RLS.
	ordReq := req
	ordReq.OrderBy = []SortSpec{{Field: "secret"}}
	ordRes, err := col.QueryRowsWithIndexes(ctxA, ordReq)
	if err != nil {
		t.Fatalf("Collection.QueryRowsWithIndexes(A, OrderBy): %v", err)
	}
	if len(ordRes.Rows) != 1 || string(ordRes.Rows[0].ID) != "a1" {
		t.Fatalf("Collection.QueryRowsWithIndexes(A, OrderBy) got=%+v, want only a1", ordRes.Rows)
	}

	// Direct QueryLateMaterialized must fail closed for non-bypass callers when RLS is enabled.
	if _, err := col.QueryLateMaterialized(ctxA, LateMaterializedQueryRequest{
		IndexPredicates: req.Predicates,
		ProjectFields:   []string{"secret"},
		Limit:           5,
	}); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("QueryLateMaterialized(A) err=%v, want ErrRLSDenied", err)
	}

	// Unauthenticated typed-column string/bool predicate scans must fail closed when RLS is enabled.
	if _, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{
		Column: "category",
	}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("RunTypedColumnStringPredicateScan err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.RunTypedColumnBoolPredicateAggregate(TypedColumnBoolPredicateAggregateRequest{
		Column: "active",
	}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("RunTypedColumnBoolPredicateAggregate err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.ReplaceTypedSourceByID([][]byte{[]byte("a1")}, nil, nil, nil); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("ReplaceTypedSourceByID err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.UpsertTypedBatch([][]byte{[]byte("a1")}, nil, nil); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("UpsertTypedBatch err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, _, err := col.UpsertTypedBatchWithStats([][]byte{[]byte("a1")}, nil, nil); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("UpsertTypedBatchWithStats err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, _, _, err := col.TryUpsertTypedBatchGroup([][]byte{[]byte("a1")}, nil, nil); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("TryUpsertTypedBatchGroup err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, _, err := col.PrepareBSONSetUpdateBatchCommandWAL(nil); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("PrepareBSONSetUpdateBatchCommandWAL err=%v, want ErrRLSMissingPrincipal", err)
	}
	if err := col.WithPreparedCommandWALMutation(func(*CommandWALAdmittedCollection) error { return nil }); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("WithPreparedCommandWALMutation err=%v, want ErrRLSMissingPrincipal", err)
	}
	if err := viewA.VisitIndexValueIDs("category", "ops", func([]byte) error { return nil }); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("viewA.VisitIndexValueIDs err=%v, want ErrRLSDenied", err)
	}
	if _, err := viewA.VisitIndexRangeIDs("category", IndexRangeOptions{}, func([]byte) (bool, error) { return true, nil }); !errors.Is(err, ErrRLSDenied) {
		t.Fatalf("viewA.VisitIndexRangeIDs err=%v, want ErrRLSDenied", err)
	}
	if _, err := col.UpdateTypedMetadataByID([][]byte{[]byte("a1")}, map[string]any{"x": 1}, nil, 1); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("UpdateTypedMetadataByID err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.DeleteChunkedDocument([]byte("a1")); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("DeleteChunkedDocument err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.SearchHybridTextCandidates(HybridTextQuery{}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("SearchHybridTextCandidates err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.SearchHybridVectorCandidates(HybridVectorQuery{}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("SearchHybridVectorCandidates err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.SearchVectorIndexWithBuffer(VectorIndexSearchOptions{}, &VectorIndexSearchBuffer{}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("SearchVectorIndexWithBuffer err=%v, want ErrRLSMissingPrincipal", err)
	}
	if _, err := col.OpenVectorIndexSearcher(VectorIndexSearcherOptions{}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("OpenVectorIndexSearcher err=%v, want ErrRLSMissingPrincipal", err)
	}

	// Caller-owned dst buffer must never receive unauthorized tenant bytes on denial.
	sentinel := bytes.Repeat([]byte("X"), 256)
	dst := sentinel[:0]
	if _, _, found, err := col.GetIntoWithFormatContext(ctxA, []byte("b1"), dst); err != nil || found {
		t.Fatalf("GetIntoWithFormatContext(A, b1) found=%v err=%v, want false/nil", found, err)
	}
	if bytes.Contains(sentinel, []byte("b-only-secret")) {
		t.Fatalf("GetIntoWithFormatContext leaked unauthorized bytes into caller dst backing array")
	}
	if _, _, found, err := viewA.GetIntoWithFormat([]byte("b1"), dst); err != nil || found {
		t.Fatalf("viewA.GetIntoWithFormat(b1) found=%v err=%v, want false/nil", found, err)
	}
	if bytes.Contains(sentinel, []byte("b-only-secret")) {
		t.Fatalf("CollectionReadView.GetIntoWithFormat leaked unauthorized bytes into caller dst backing array")
	}
}

func TestRLS_MutateByFilterBypass(t *testing.T) {
	_, mgr := openRLSTestManager(t)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "events_json",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection(json): %v", err)
	}
	col, err := mgr.OpenCollection("events_json")
	if err != nil {
		t.Fatalf("OpenCollection(json): %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "events_tv1",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatTemplateV1,
		},
	}); err != nil {
		t.Fatalf("CreateCollection(tv1): %v", err)
	}
	colTV1, err := mgr.OpenCollection("events_tv1")
	if err != nil {
		t.Fatalf("OpenCollection(tv1): %v", err)
	}
	colTV1.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxBypass := WithPrincipal(context.Background(), Principal{AllowBypass: true})

	if _, err := col.InsertContext(ctxA, []byte("j1"), []byte(`{"tenant_id":"tenant-a","status":"old"}`)); err != nil {
		t.Fatalf("InsertContext(j1): %v", err)
	}
	if _, err := col.InsertContext(ctxA, []byte("j2"), []byte(`{"tenant_id":"tenant-a","status":"old"}`)); err != nil {
		t.Fatalf("InsertContext(j2): %v", err)
	}

	// Single-document empty-filter update with AllowBypass must succeed.
	mut := DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "status", Value: FieldString("patched")}}}
	res, err := col.MutateByFilter(ctxBypass, DocumentFilter{}, mut, MutateByFilterOptions{Multi: false})
	if err != nil {
		t.Fatalf("MutateByFilter(json, single, bypass) err=%v", err)
	}
	if res.MatchedCount != 1 || res.ModifiedCount != 1 {
		t.Fatalf("MutateByFilter(json, single, bypass) res=%+v, want matched=1 modified=1", res)
	}

	// Multi-document update with AllowBypass must update all matching documents.
	mutAll := DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "status", Value: FieldString("all-updated")}}}
	res, err = col.MutateByFilter(ctxBypass, DocumentFilter{}, mutAll, MutateByFilterOptions{Multi: true})
	if err != nil {
		t.Fatalf("MutateByFilter(json, multi, bypass) err=%v", err)
	}
	if res.MatchedCount != 2 || res.ModifiedCount != 2 {
		t.Fatalf("MutateByFilter(json, multi, bypass) res=%+v, want matched=2 modified=2", res)
	}

	// Upsert with AllowBypass when filter matches nothing must succeed.
	upsertMut := DocumentMutation{Ops: []FieldMutation{
		{Op: FieldOpSet, Path: "tenant_id", Value: FieldString("tenant-a")},
		{Op: FieldOpSet, Path: "status", Value: FieldString("upserted")},
	}}
	res, err = col.MutateByFilter(ctxBypass, DocumentFilter{
		Predicates: []FieldPredicate{{Field: "status", Op: FilterOpEq, Value: FieldString("missing")}},
	}, upsertMut, MutateByFilterOptions{
		Multi:    false,
		Upsert:   true,
		UpsertID: []byte("j3"),
	})
	if err != nil {
		t.Fatalf("MutateByFilter(json, upsert, bypass) err=%v", err)
	}
	if !res.Upserted || string(res.UpsertedID) != "j3" {
		t.Fatalf("MutateByFilter(json, upsert, bypass) res=%+v, want Upserted=true UpsertedID=j3", res)
	}

	// Template-v1 multi-document empty-filter patch fast path with AllowBypass must succeed.
	tv1Doc, err := EncodeTemplateV1DocumentJSON([]byte(`{"tenant_id":"tenant-a","status":"old"}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
	}
	if _, err := colTV1.InsertContext(ctxA, []byte("t1"), tv1Doc); err != nil {
		t.Fatalf("InsertContext(t1): %v", err)
	}
	res, err = colTV1.MutateByFilter(ctxBypass, DocumentFilter{}, mutAll, MutateByFilterOptions{Multi: true})
	if err != nil {
		t.Fatalf("MutateByFilter(tv1, multi, bypass) err=%v", err)
	}
	if res.MatchedCount != 1 || res.ModifiedCount != 1 {
		t.Fatalf("MutateByFilter(tv1, multi, bypass) res=%+v, want matched=1 modified=1", res)
	}
}

func TestRLS_DeleteBatchColumnShreddedNonColumn(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	database := openCollectionCommandWALDB(t, dir)
	mgr := NewCollectionManager(database)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = database.Close()
	})
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "shredded_rls",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString},
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString},
				},
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("shredded_rls")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant-a"})
	ctxB := WithPrincipal(context.Background(), Principal{TenantID: "tenant-b"})

	if _, err := col.InsertContext(ctxA, []byte("a1"), []byte(`{"tenant_id":"tenant-a","kind":"span","body":"alpha"}`)); err != nil {
		t.Fatalf("InsertContext(a1): %v", err)
	}
	if _, err := col.InsertContext(ctxB, []byte("b1"), []byte(`{"tenant_id":"tenant-b","kind":"span","body":"beta"}`)); err != nil {
		t.Fatalf("InsertContext(b1): %v", err)
	}

	// Verify GetContext reconstructs tenant_id and authorizes tenant A.
	if doc, err := col.GetContext(ctxA, []byte("a1")); err != nil || !bytes.Contains(doc, []byte(`"tenant-a"`)) {
		t.Fatalf("GetContext(A, a1) err=%v doc=%s", err, doc)
	}

	// Cross-tenant DeleteBatchContext must fail closed with ErrNotFound and delete nothing.
	if n, err := col.DeleteBatchContext(ctxA, [][]byte{[]byte("b1")}); !errors.Is(err, ErrNotFound) || n != 0 {
		t.Fatalf("DeleteBatchContext(A, b1) n=%d err=%v, want 0/ErrNotFound", n, err)
	}

	// Owned DeleteBatchContext must reconstruct tenant_id from shredded column and delete cleanly.
	if n, err := col.DeleteBatchContext(ctxA, [][]byte{[]byte("a1")}); err != nil || n != 1 {
		t.Fatalf("DeleteBatchContext(A, a1) n=%d err=%v, want 1/nil", n, err)
	}
	if _, err := col.GetContext(ctxA, []byte("a1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetContext(A, a1 after delete) err=%v, want ErrNotFound", err)
	}
	// Tenant B's document remains intact.
	if _, err := col.GetContext(ctxB, []byte("b1")); err != nil {
		t.Fatalf("GetContext(B, b1) err=%v, want nil", err)
	}
}
