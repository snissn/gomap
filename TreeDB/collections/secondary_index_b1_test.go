package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func b1MarshalDoc(t *testing.T, format DocumentFormat, fields map[string]any) []byte {
	t.Helper()
	if format == DocumentFormatBSON {
		raw, err := bson.Marshal(fields)
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		return raw
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if format == DocumentFormatTemplateV1 {
		enc, err := EncodeTemplateV1DocumentJSON(raw)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return enc
	}
	return raw
}

func b1Formats() []DocumentFormat {
	return []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1, DocumentFormatBSON}
}

func TestCompoundOrderedIndexAcrossAllFormats(t *testing.T) {
	for _, format := range b1Formats() {
		t.Run(string(format), func(t *testing.T) {
			dir := t.TempDir()
			openDB := func() (*backenddb.DB, *CollectionManager) {
				db, err := backenddb.Open(backenddb.Options{Dir: dir})
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				return db, NewCollectionManager(db)
			}

			db, mgr := openDB()
			_, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "events",
				Options: CollectionOptions{DocumentFormat: format},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("events")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Insert initial rows before CreateIndex to exercise backfill.
			_, err = col.InsertBatch(
				[][]byte{[]byte("d1"), []byte("d2"), []byte("d3")},
				[][]byte{
					b1MarshalDoc(t, format, map[string]any{"_id": "d1", "tenant": "acme", "score": int64(10), "seq": int64(1)}),
					b1MarshalDoc(t, format, map[string]any{"_id": "d2", "tenant": "acme", "score": int64(30), "seq": int64(2)}),
					b1MarshalDoc(t, format, map[string]any{"_id": "d3", "tenant": "beta", "score": int64(20), "seq": int64(3)}),
				},
			)
			if err != nil {
				t.Fatalf("InsertBatch initial: %v", err)
			}

			// Create 3-component asc/desc/asc compound index (backfills d1..d3).
			if _, err := col.CreateIndex(IndexDefinition{
				Name:      "tenant_score_seq",
				ValueType: IndexValueBSONOrderedV2,
				Components: []IndexComponent{
					{Field: "tenant", Direction: IndexDirectionAscending},
					{Field: "score", Direction: IndexDirectionDescending},
					{Field: "seq", Direction: IndexDirectionAscending},
				},
			}); err != nil {
				t.Fatalf("CreateIndex: %v", err)
			}

			// Insert single doc d4.
			if _, err := col.Insert([]byte("d4"), b1MarshalDoc(t, format, map[string]any{"_id": "d4", "tenant": "acme", "score": int64(20), "seq": int64(4)})); err != nil {
				t.Fatalf("Insert d4: %v", err)
			}

			// Query tenant="acme" -> score DESC => d2(30), d4(20), d1(10).
			ids, truncated, err := col.FindByCompoundIndexRange("tenant_score_seq", CompoundIndexRangeOptions{
				PrefixValues: []any{"acme"},
				Limit:        10,
			})
			if err != nil || truncated {
				t.Fatalf("FindByCompoundIndexRange err=%v truncated=%v", err, truncated)
			}
			got := b1IDsToStrings(ids)
			want := []string{"d2", "d4", "d1"}
			if !stringsSliceEqual(got, want) {
				t.Fatalf("acme order=%v want %v", got, want)
			}

			// UpdateBatch: raise d1 score from 10 -> 50.
			d1Updated := b1MarshalDoc(t, format, map[string]any{"_id": "d1", "tenant": "acme", "score": int64(50), "seq": int64(1)})
			if _, err := col.UpdateBatch([]UpdateBatchItem{{
				DocumentID: []byte("d1"),
				Update:     func([]byte) ([]byte, bool, error) { return d1Updated, true, nil },
			}}); err != nil {
				t.Fatalf("UpdateBatch: %v", err)
			}

			// Delete d4.
			if _, err := col.DeleteBatch([][]byte{[]byte("d4")}); err != nil {
				t.Fatalf("DeleteBatch: %v", err)
			}

			// Range on score in [25, 60] for tenant="acme" -> d1(50), d2(30).
			ids, truncated, err = col.FindByCompoundIndexRange("tenant_score_seq", CompoundIndexRangeOptions{
				PrefixValues: []any{"acme"},
				Lower:        IndexRangeBound{Value: int64(25), Inclusive: true},
				Upper:        IndexRangeBound{Value: int64(60), Inclusive: true},
				Limit:        10,
			})
			if err != nil || truncated {
				t.Fatalf("range after update/delete err=%v truncated=%v", err, truncated)
			}
			if got := b1IDsToStrings(ids); !stringsSliceEqual(got, []string{"d1", "d2"}) {
				t.Fatalf("acme range=%v want [d1 d2]", got)
			}

			// Close & reopen to verify persisted schema + roots + WAL replay.
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}

			db, mgr = openDB()
			defer func() {
				_ = mgr.Close()
				_ = db.Close()
			}()
			col, err = mgr.OpenCollection("events")
			if err != nil {
				t.Fatalf("reopen OpenCollection: %v", err)
			}
			ids, truncated, err = col.FindByCompoundIndexRange("tenant_score_seq", CompoundIndexRangeOptions{
				PrefixValues: []any{"acme"},
				Limit:        10,
			})
			if err != nil || truncated {
				t.Fatalf("reopen FindByCompoundIndexRange err=%v truncated=%v", err, truncated)
			}
			if got := b1IDsToStrings(ids); !stringsSliceEqual(got, []string{"d1", "d2"}) {
				t.Fatalf("reopen acme=%v want [d1 d2]", got)
			}
		})
	}
}

func TestCompoundMultiKeySingleAndDualArrayAcrossFormats(t *testing.T) {
	for _, format := range b1Formats() {
		t.Run(string(format), func(t *testing.T) {
			db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mgr := NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()

			_, err = mgr.CreateCollection(&CollectionMeta{
				Name:    "items",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{{
					Name:      "tags_rank",
					ValueType: IndexValueBSONOrderedV2,
					MultiKey:  true,
					Components: []IndexComponent{
						{Field: "tags", Direction: IndexDirectionAscending},
						{Field: "rank", Direction: IndexDirectionDescending},
					},
				}},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("items")
			if err != nil {
				t.Fatal(err)
			}

			// Single array component with duplicate elements -> deduped cleanly.
			_, err = col.InsertBatch(
				[][]byte{[]byte("a"), []byte("b")},
				[][]byte{
					b1MarshalDoc(t, format, map[string]any{"_id": "a", "tags": []string{"go", "db", "go"}, "rank": int64(5)}),
					b1MarshalDoc(t, format, map[string]any{"_id": "b", "tags": []string{"go", "ml"}, "rank": int64(10)}),
				},
			)
			if err != nil {
				t.Fatalf("InsertBatch single-array multikey: %v", err)
			}

			ids, _, err := col.FindByCompoundIndexRange("tags_rank", CompoundIndexRangeOptions{
				PrefixValues: []any{"go"},
				Limit:        10,
			})
			if err != nil {
				t.Fatalf("FindByCompoundIndexRange: %v", err)
			}
			if got := b1IDsToStrings(ids); !stringsSliceEqual(got, []string{"b", "a"}) {
				t.Fatalf("tags=go rank DESC got=%v want [b a]", got)
			}

			// Two array-valued components in the same compound index MUST fail closed.
			badDoc := b1MarshalDoc(t, format, map[string]any{"_id": "bad", "tags": []string{"go"}, "rank": []int64{1, 2}})
			if _, err := col.Insert([]byte("bad"), badDoc); err == nil || !strings.Contains(err.Error(), "multiple array-valued components") {
				t.Fatalf("dual-array compound insert err=%v want multiple-array error", err)
			}
			if doc, err := col.Get([]byte("bad")); err != nil || doc != nil {
				t.Fatalf("failed dual-array insert leaked primary doc=%q err=%v", doc, err)
			}
		})
	}
}

func TestSparseAndPartialFilterIndexesAcrossFormats(t *testing.T) {
	for _, format := range b1Formats() {
		t.Run(string(format), func(t *testing.T) {
			dir := t.TempDir()
			db, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatal(err)
			}
			mgr := NewCollectionManager(db)

			pf := &IndexPartialFilter{
				Conditions: []IndexPartialCondition{
					{Field: "status", Op: IndexPartialOpEq, Value: "active"},
					{Field: "score", Op: IndexPartialOpGte, Value: int64(10)},
					{Field: "tier", Op: IndexPartialOpIn, Values: []any{"pro", "enterprise"}},
					{Field: "deleted", Op: IndexPartialOpExists, Value: false},
				},
			}

			_, err = mgr.CreateCollection(&CollectionMeta{
				Name:    "users",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{
						Name:      "sparse_email",
						Field:     "email",
						ValueType: IndexValueBSONOrderedV2,
						Sparse:    true,
					},
					{
						Name:          "partial_active_score",
						Field:         "score",
						ValueType:     IndexValueBSONOrderedV2,
						PartialFilter: pf,
					},
				},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("users")
			if err != nil {
				t.Fatal(err)
			}

			_, err = col.InsertBatch(
				[][]byte{[]byte("u1"), []byte("u2"), []byte("u3"), []byte("u4")},
				[][]byte{
					b1MarshalDoc(t, format, map[string]any{"_id": "u1", "email": "a@ex.com", "status": "active", "score": int64(20), "tier": "pro"}),
					b1MarshalDoc(t, format, map[string]any{"_id": "u2", "email": nil, "status": "active", "score": int64(5), "tier": "pro"}),
					b1MarshalDoc(t, format, map[string]any{"_id": "u3", "status": "inactive", "score": int64(50), "tier": "enterprise"}),
					b1MarshalDoc(t, format, map[string]any{"_id": "u4", "email": "d@ex.com", "status": "active", "score": int64(30), "tier": "enterprise", "deleted": true}),
				},
			)
			if err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			// Sparse index must contain only u1 and u4 (skipping u2 null and u3 missing).
			sparseRes, err := col.RunCoveringIndexQuery(context.Background(), CoveringIndexQueryRequest{
				IndexName:            "sparse_email",
				Kind:                 CoveringIndexQueryCount,
				AllowPartialOrSparse: true,
			})
			if err != nil {
				t.Fatalf("sparse covering count: %v", err)
			}
			if sparseRes.Count != 2 {
				t.Fatalf("sparse_email count=%d want 2", sparseRes.Count)
			}

			// Partial index must contain only u1 initially.
			partialRes, err := col.RunCoveringIndexQuery(context.Background(), CoveringIndexQueryRequest{
				IndexName:          "partial_active_score",
				Kind:               CoveringIndexQueryCount,
				QueryPartialFilter: pf,
			})
			if err != nil {
				t.Fatalf("partial covering count: %v", err)
			}
			if partialRes.Count != 1 {
				t.Fatalf("partial_active_score count=%d want 1", partialRes.Count)
			}

			// Update u1 -> stops matching (status=paused), u3 -> starts matching (status=active).
			u1Updated := b1MarshalDoc(t, format, map[string]any{"_id": "u1", "email": "a@ex.com", "status": "paused", "score": int64(20), "tier": "pro"})
			u3Updated := b1MarshalDoc(t, format, map[string]any{"_id": "u3", "email": "c@ex.com", "status": "active", "score": int64(50), "tier": "enterprise"})
			if _, err := col.UpdateBatch([]UpdateBatchItem{
				{DocumentID: []byte("u1"), Update: func([]byte) ([]byte, bool, error) { return u1Updated, true, nil }},
				{DocumentID: []byte("u3"), Update: func([]byte) ([]byte, bool, error) { return u3Updated, true, nil }},
			}); err != nil {
				t.Fatalf("UpdateBatch: %v", err)
			}

			// Now partial_active_score should contain ONLY u3 (score=50).
			ids, err := col.FindByIndexValue("partial_active_score", int64(20))
			if err != nil {
				t.Fatalf("FindByIndexValue u1 old: %v", err)
			}
			if len(ids) != 0 {
				t.Fatalf("expected u1 removed from partial index, got %q", ids)
			}
			ids, err = col.FindByIndexValue("partial_active_score", int64(50))
			if err != nil {
				t.Fatalf("FindByIndexValue u3 new: %v", err)
			}
			if got := b1IDsToStrings(ids); !stringsSliceEqual(got, []string{"u3"}) {
				t.Fatalf("expected [u3] in partial index, got %v", got)
			}

			// Reopen and verify persisted partial/sparse metadata and entries.
			if err := mgr.Close(); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mgr = NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()
			col, err = mgr.OpenCollection("users")
			if err != nil {
				t.Fatal(err)
			}
			reopenRes, err := col.RunCoveringIndexQuery(context.Background(), CoveringIndexQueryRequest{
				IndexName:          "partial_active_score",
				Kind:               CoveringIndexQueryCount,
				QueryPartialFilter: pf,
			})
			if err != nil || reopenRes.Count != 1 {
				t.Fatalf("reopen partial count=%d err=%v want 1", reopenRes.Count, err)
			}
		})
	}
}

func TestTTLExpirationAndSweeperAcrossFormats(t *testing.T) {
	expireSec := int64(60)
	negSec := int64(-1)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	// Validation checks.
	{
		db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		mgr := NewCollectionManager(db)
		_, err = mgr.CreateCollection(&CollectionMeta{
			Name: "bad_ttl",
			Indexes: []IndexDefinition{{
				Name: "ttl_neg", Field: "ts", ValueType: IndexValueInt64, ExpireAfterSeconds: &negSec,
			}},
		})
		if err == nil {
			t.Fatal("expected negative expire_after_seconds rejection")
		}
		_, err = mgr.CreateCollection(&CollectionMeta{
			Name: "bad_ttl_unique",
			Indexes: []IndexDefinition{{
				Name: "ttl_u", Field: "ts", ValueType: IndexValueInt64, Unique: true, ExpireAfterSeconds: &expireSec,
			}},
		})
		if err == nil {
			t.Fatal("expected unique TTL rejection")
		}
		_ = mgr.Close()
		_ = db.Close()
	}

	for _, format := range b1Formats() {
		t.Run(string(format), func(t *testing.T) {
			db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mgr := NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()

			_, err = mgr.CreateCollection(&CollectionMeta{
				Name:    "sessions",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{Name: "ttl_ts", Field: "created_at", ValueType: IndexValueBSONOrderedV2, ExpireAfterSeconds: &expireSec},
					{Name: "by_user", Field: "user", ValueType: IndexValueString},
				},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("sessions")
			if err != nil {
				t.Fatal(err)
			}

			expiredSecVal := now.Add(-120 * time.Second).Unix()
			expiredMillisVal := now.Add(-90 * time.Second).UnixMilli()
			expiredRFC3339 := now.Add(-75 * time.Second).Format(time.RFC3339Nano)
			freshSecVal := now.Add(-10 * time.Second).Unix()

			docs := [][]byte{
				b1MarshalDoc(t, format, map[string]any{"_id": "s1", "user": "alice", "created_at": expiredSecVal}),
				b1MarshalDoc(t, format, map[string]any{"_id": "s2", "user": "bob", "created_at": expiredMillisVal}),
				b1MarshalDoc(t, format, map[string]any{"_id": "s3", "user": "carol", "created_at": expiredRFC3339}),
				b1MarshalDoc(t, format, map[string]any{"_id": "s4", "user": "dave", "created_at": freshSecVal}),
			}
			ids := [][]byte{[]byte("s1"), []byte("s2"), []byte("s3"), []byte("s4")}
			if format == DocumentFormatBSON {
				docs = append(docs, b1MarshalDoc(t, format, map[string]any{"_id": "s5", "user": "erin", "created_at": bson.NewDateTimeFromTime(now.Add(-180 * time.Second))}))
				ids = append(ids, []byte("s5"))
			}

			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			// First purge with maxDeletes=2 -> deletes 2, sets Truncated=true.
			st1, err := col.PurgeExpiredTTL(context.Background(), now, 2)
			if err != nil {
				t.Fatalf("PurgeExpiredTTL(2): %v", err)
			}
			if st1.DocsDeleted != 2 || !st1.Truncated {
				t.Fatalf("st1=%+v want DocsDeleted=2 Truncated=true", st1)
			}

			// Second purge unlimited -> deletes remaining expired docs, leaves s4.
			st2, err := col.PurgeExpiredTTL(context.Background(), now, 0)
			if err != nil {
				t.Fatalf("PurgeExpiredTTL(0): %v", err)
			}
			wantRemaining := 1
			if format == DocumentFormatBSON {
				wantRemaining = 2
			}
			if st2.DocsDeleted != wantRemaining || st2.Truncated {
				t.Fatalf("st2=%+v want DocsDeleted=%d Truncated=false", st2, wantRemaining)
			}

			// Verify s4 remains and secondary index by_user for alice is gone.
			if got, err := col.Get([]byte("s4")); err != nil || got == nil {
				t.Fatalf("fresh doc s4 missing: doc=%q err=%v", got, err)
			}
			if aliceIDs, err := col.FindByIndex("by_user", "alice"); err != nil || len(aliceIDs) != 0 {
				t.Fatalf("expired doc secondary index leaked: ids=%q err=%v", aliceIDs, err)
			}
		})
	}

	// Background TTL sweeper lifecycle & zero goroutine leak on Close().
	t.Run("background_sweeper", func(t *testing.T) {
		db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		mgr := NewCollectionManager(db)
		zeroSec := int64(0)
		_, err = mgr.CreateCollection(&CollectionMeta{
			Name: "ephemeral",
			Indexes: []IndexDefinition{{
				Name: "ttl_ts", Field: "ts", ValueType: IndexValueInt64, ExpireAfterSeconds: &zeroSec,
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		col, err := mgr.OpenCollection("ephemeral")
		if err != nil {
			t.Fatal(err)
		}
		oldTs := time.Now().UTC().Add(-10 * time.Second).Unix()
		if _, err := col.Insert([]byte("old1"), b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "old1", "ts": oldTs})); err != nil {
			t.Fatal(err)
		}
		if err := mgr.StartTTLSweeper(15 * time.Millisecond); err != nil {
			t.Fatalf("StartTTLSweeper: %v", err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			doc, err := col.Get([]byte("old1"))
			if err == nil && doc == nil {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if doc, err := col.Get([]byte("old1")); err != nil || doc != nil {
			t.Fatalf("background sweeper did not purge old1: doc=%q err=%v", doc, err)
		}
		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close with active TTL sweeper: %v", err)
		}
	})
}

func TestCoveringIndexQueryAcrossFormats(t *testing.T) {
	for _, format := range b1Formats() {
		t.Run(string(format), func(t *testing.T) {
			db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mgr := NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()

			_, err = mgr.CreateCollection(&CollectionMeta{
				Name:    "metrics",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{
						Name:      "region_latency",
						ValueType: IndexValueBSONOrderedV2,
						Components: []IndexComponent{
							{Field: "region", Direction: IndexDirectionAscending},
							{Field: "latency", Direction: IndexDirectionAscending},
						},
					},
					{
						Name:      "tags_mk",
						Field:     "tags",
						ValueType: IndexValueString,
						MultiKey:  true,
					},
					{
						Name:      "sparse_code",
						Field:     "code",
						ValueType: IndexValueString,
						Sparse:    true,
					},
				},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("metrics")
			if err != nil {
				t.Fatal(err)
			}

			_, err = col.InsertBatch(
				[][]byte{[]byte("m1"), []byte("m2"), []byte("m3"), []byte("m4"), []byte("m5")},
				[][]byte{
					b1MarshalDoc(t, format, map[string]any{"_id": "m1", "region": "us", "latency": int64(10), "tags": []string{"a", "b"}, "code": "x"}),
					b1MarshalDoc(t, format, map[string]any{"_id": "m2", "region": "us", "latency": int64(30), "tags": []string{"b"}}),
					b1MarshalDoc(t, format, map[string]any{"_id": "m3", "region": "us", "latency": int64(20), "tags": []string{"a"}}),
					b1MarshalDoc(t, format, map[string]any{"_id": "m4", "region": "eu", "latency": int64(5), "tags": []string{"c"}}),
					b1MarshalDoc(t, format, map[string]any{"_id": "m5", "region": "eu", "latency": int64(15), "tags": []string{"c"}}),
				},
			)
			if err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			ctx := context.Background()

			// 1. COUNT(*)
			cnt, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
				IndexName: "region_latency",
				Kind:      CoveringIndexQueryCount,
				Prefix:    []any{"us"},
			})
			if err != nil {
				t.Fatalf("COUNT: %v", err)
			}
			if cnt.Count != 3 || cnt.Diagnostics.PrimaryDocsRead != 0 || cnt.Diagnostics.IndexEntriesScanned != 3 {
				t.Fatalf("COUNT got=%+v want Count=3 PrimaryDocsRead=0 Scanned=3", cnt)
			}

			// 2. MIN / MAX on latency for region="us"
			minRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
				IndexName:       "region_latency",
				Kind:            CoveringIndexQueryMin,
				Prefix:          []any{"us"},
				TargetComponent: 1,
			})
			if err != nil || !minRes.HasScalar || minRes.Scalar.Int64 != 10 || minRes.Diagnostics.PrimaryDocsRead != 0 {
				t.Fatalf("MIN got=%+v err=%v want 10", minRes, err)
			}
			maxRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
				IndexName:       "region_latency",
				Kind:            CoveringIndexQueryMax,
				Prefix:          []any{"us"},
				TargetComponent: 1,
			})
			if err != nil || !maxRes.HasScalar || maxRes.Scalar.Int64 != 30 || maxRes.Diagnostics.PrimaryDocsRead != 0 {
				t.Fatalf("MAX got=%+v err=%v want 30", maxRes, err)
			}

			// 3. DISTINCT on region
			distRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
				IndexName:       "region_latency",
				Kind:            CoveringIndexQueryDistinct,
				TargetComponent: 0,
			})
			if err != nil || len(distRes.DistinctValues) != 2 || distRes.DistinctValues[0].String != "eu" || distRes.DistinctValues[1].String != "us" {
				t.Fatalf("DISTINCT got=%+v err=%v want [eu us]", distRes, err)
			}

			// 4. GROUP BY region with COUNT + MIN/MAX latency
			grpRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
				IndexName:         "region_latency",
				Kind:              CoveringIndexQueryGroupBy,
				GroupByComponents: 1,
				GroupByComputeMin: true,
				GroupByComputeMax: true,
				TargetComponent:   1,
			})
			if err != nil || grpRes.Diagnostics.PrimaryDocsRead != 0 {
				t.Fatalf("GROUP BY err=%v diag=%+v", err, grpRes.Diagnostics)
			}
			if len(grpRes.Groups) != 2 {
				t.Fatalf("GROUP BY len=%d want 2 (%+v)", len(grpRes.Groups), grpRes.Groups)
			}
			if grpRes.Groups[0].Keys[0].String != "eu" || grpRes.Groups[0].Count != 2 || grpRes.Groups[0].Min.Int64 != 5 || grpRes.Groups[0].Max.Int64 != 15 {
				t.Fatalf("eu group=%+v", grpRes.Groups[0])
			}
			if grpRes.Groups[1].Keys[0].String != "us" || grpRes.Groups[1].Count != 3 || grpRes.Groups[1].Min.Int64 != 10 || grpRes.Groups[1].Max.Int64 != 30 {
				t.Fatalf("us group=%+v", grpRes.Groups[1])
			}

			// 5. Fail-closed checks: MultiKey on COUNT/GROUP BY, Sparse without opt-in.
			if _, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{IndexName: "tags_mk", Kind: CoveringIndexQueryCount}); err == nil {
				t.Fatal("expected fail-closed error for MultiKey COUNT")
			}
			if _, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{IndexName: "tags_mk", Kind: CoveringIndexQueryGroupBy}); err == nil {
				t.Fatal("expected fail-closed error for MultiKey GROUP BY")
			}
			if _, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{IndexName: "sparse_code", Kind: CoveringIndexQueryCount}); err == nil {
				t.Fatal("expected fail-closed error for Sparse COUNT without opt-in")
			}
		})
	}
}

func TestIndexedRowQueryIntersectionUnionAndPointerSort(t *testing.T) {
	for _, format := range b1Formats() {
		t.Run(string(format), func(t *testing.T) {
			opts := backenddb.Options{Dir: t.TempDir()}
			opts.ValueLog.PointerThreshold = 1 // force external ValuePtr storage
			db, err := backenddb.Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mgr := NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()

			_, err = mgr.CreateCollection(&CollectionMeta{
				Name:    "orders",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{
					{Name: "by_status", Field: "status", ValueType: IndexValueString},
					{Name: "by_amount", Field: "amount", ValueType: IndexValueInt64},
					{
						Name:      "by_region_tier",
						ValueType: IndexValueBSONOrderedV2,
						Components: []IndexComponent{
							{Field: "region", Direction: IndexDirectionAscending},
							{Field: "tier", Direction: IndexDirectionAscending},
						},
					},
				},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("orders")
			if err != nil {
				t.Fatal(err)
			}

			pad := strings.Repeat("payload-", 64)
			_, err = col.InsertBatch(
				[][]byte{[]byte("o1"), []byte("o2"), []byte("o3"), []byte("o4"), []byte("o5")},
				[][]byte{
					b1MarshalDoc(t, format, map[string]any{"_id": "o1", "status": "open", "amount": int64(100), "region": "us", "tier": "gold", "note": "keep", "pad": pad}),
					b1MarshalDoc(t, format, map[string]any{"_id": "o2", "status": "open", "amount": int64(250), "region": "us", "tier": "gold", "note": "drop", "pad": pad}),
					b1MarshalDoc(t, format, map[string]any{"_id": "o3", "status": "closed", "amount": int64(300), "region": "us", "tier": "gold", "note": "keep", "pad": pad}),
					b1MarshalDoc(t, format, map[string]any{"_id": "o4", "status": "open", "amount": int64(180), "region": "eu", "tier": "silver", "note": "keep", "pad": pad}),
					b1MarshalDoc(t, format, map[string]any{"_id": "o5", "status": "open", "amount": int64(50), "region": "us", "tier": "gold", "note": "keep", "pad": pad}),
				},
			)
			if err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}

			ctx := context.Background()

			// Reusable EvaluateIndexPredicate + set algebra check.
			sOpen, err := col.EvaluateIndexPredicate(ctx, IndexedScalarPredicate{IndexName: "by_status", Op: IndexedPredicateEq, Value: "open"})
			if err != nil || sOpen.Len() != 4 {
				t.Fatalf("EvaluateIndexPredicate open=%d err=%v want 4", sOpen.Len(), err)
			}
			sHigh, err := col.EvaluateIndexPredicate(ctx, IndexedScalarPredicate{
				IndexName: "by_amount",
				Op:        IndexedPredicateRange,
				Lower:     IndexRangeBound{Value: int64(100), Inclusive: true},
				Upper:     IndexRangeBound{Unbounded: true},
			})
			if err != nil || sHigh.Len() != 4 {
				t.Fatalf("EvaluateIndexPredicate high=%d err=%v want 4", sHigh.Len(), err)
			}
			inter := IntersectSortedDocIDSets(sOpen, sHigh)
			if inter.Len() != 3 {
				t.Fatalf("intersection len=%d want 3 (o1,o2,o4)", inter.Len())
			}

			// Multi-index AND intersection + ResidualFilter + RowFieldProjector.
			res, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
				Combinator: IndexedPredicateAnd,
				Predicates: []IndexedScalarPredicate{
					{IndexName: "by_status", Op: IndexedPredicateEq, Value: "open"},
					{IndexName: "by_amount", Op: IndexedPredicateRange, Lower: IndexRangeBound{Value: int64(100), Inclusive: true}, Upper: IndexRangeBound{Unbounded: true}},
					{IndexName: "by_region_tier", Op: IndexedPredicateEq, Prefix: []any{"us"}, Value: "gold"},
				},
				ProjectFields: []string{"status", "amount", "note"},
				ResidualFilter: &IndexPartialFilter{
					Conditions: []IndexPartialCondition{
						{Field: "note", Op: IndexPartialOpEq, Value: "keep"},
					},
				},
				Limit: 10,
			})
			if err != nil {
				t.Fatalf("QueryRowsWithIndexes AND: %v", err)
			}
			if len(res.Rows) != 1 || string(res.Rows[0].ID) != "o1" {
				t.Fatalf("AND rows=%+v want [o1]", res.Rows)
			}
			if string(res.Rows[0].Values[0].Bytes) != "open" || res.Rows[0].Values[1].Int64 != 100 || string(res.Rows[0].Values[2].Bytes) != "keep" {
				t.Fatalf("projected values=%+v", res.Rows[0].Values)
			}
			if res.Diagnostics.IntersectedDocs != 2 || res.Diagnostics.RowsFetched != 2 {
				t.Fatalf("diagnostics=%+v want IntersectedDocs=2 RowsFetched=2", res.Diagnostics)
			}

			// OR union with IN predicate + Limit=2.
			orRes, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
				Combinator: IndexedPredicateOr,
				Predicates: []IndexedScalarPredicate{
					{IndexName: "by_status", Op: IndexedPredicateIn, Values: []any{"closed"}},
					{IndexName: "by_amount", Op: IndexedPredicateEq, Value: int64(50)},
				},
				ProjectFields: []string{"amount"},
				Limit:         2,
			})
			if err != nil {
				t.Fatalf("QueryRowsWithIndexes OR: %v", err)
			}
			if len(orRes.Rows) != 2 || string(orRes.Rows[0].ID) != "o3" || string(orRes.Rows[1].ID) != "o5" {
				t.Fatalf("OR rows=%+v want [o3 o5]", orRes.Rows)
			}
		})
	}
}

func b1IDsToStrings(ids [][]byte) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = string(id)
	}
	return out
}

func stringsSliceEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestTTLPurgeRevalidatesRefreshedDoc(t *testing.T) {
	expireSec := int64(60)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	for _, format := range b1Formats() {
		t.Run(string(format), func(t *testing.T) {
			db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mgr := NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()

			_, err = mgr.CreateCollection(&CollectionMeta{
				Name:    "sessions",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{{
					Name:               "ttl_ts",
					Field:              "created_at",
					ValueType:          IndexValueBSONOrderedV2,
					ExpireAfterSeconds: &expireSec,
				}},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("sessions")
			if err != nil {
				t.Fatal(err)
			}

			expiredTS := now.Add(-120 * time.Second).Unix()
			freshTS := now.Add(-5 * time.Second).Unix()
			if _, err := col.InsertBatch(
				[][]byte{[]byte("s1"), []byte("s2")},
				[][]byte{
					b1MarshalDoc(t, format, map[string]any{"_id": "s1", "created_at": expiredTS}),
					b1MarshalDoc(t, format, map[string]any{"_id": "s2", "created_at": expiredTS}),
				},
			); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			// Simulate a concurrent writer refreshing s1 between the TTL index scan
			// and the deletion transaction.
			refreshedDoc := b1MarshalDoc(t, format, map[string]any{"_id": "s1", "created_at": freshTS})
			hook := func() {
				if _, err := col.UpdateBatch([]UpdateBatchItem{{
					DocumentID: []byte("s1"),
					Update:     func([]byte) ([]byte, bool, error) { return refreshedDoc, true, nil },
				}}); err != nil {
					t.Errorf("concurrent refresh update failed: %v", err)
				}
			}
			col.testPurgeTTLBeforeDeleteHook.Store(&hook)
			defer col.testPurgeTTLBeforeDeleteHook.Store(nil)

			st, err := col.PurgeExpiredTTL(context.Background(), now, 0)
			if err != nil {
				t.Fatalf("PurgeExpiredTTL: %v", err)
			}
			if st.DocsDeleted != 1 {
				t.Fatalf("DocsDeleted=%d want 1 (only s2; refreshed s1 must survive)", st.DocsDeleted)
			}
			if doc, err := col.Get([]byte("s1")); err != nil || doc == nil {
				t.Fatalf("refreshed doc s1 was erroneously deleted: doc=%q err=%v", doc, err)
			}
			if doc, err := col.Get([]byte("s2")); err != nil || doc != nil {
				t.Fatalf("expired doc s2 was not deleted: doc=%q err=%v", doc, err)
			}
		})
	}
}

func TestTTLBSONTimestampExpiration(t *testing.T) {
	expireSec := int64(60)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name:    "oplog",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: []IndexDefinition{{
			Name:               "ttl_op_ts",
			Field:              "ts",
			ValueType:          IndexValueBSONOrderedV2,
			ExpireAfterSeconds: &expireSec,
		}},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("oplog")
	if err != nil {
		t.Fatal(err)
	}

	expiredDoc := b1MarshalDoc(t, DocumentFormatBSON, map[string]any{"_id": "t1", "ts": bson.Timestamp{T: 1, I: 1}})
	freshDoc := b1MarshalDoc(t, DocumentFormatBSON, map[string]any{"_id": "t2", "ts": bson.Timestamp{T: uint32(now.Add(-10 * time.Second).Unix()), I: 1}})
	if _, err := col.InsertBatch([][]byte{[]byte("t1"), []byte("t2")}, [][]byte{expiredDoc, freshDoc}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	st, err := col.PurgeExpiredTTL(context.Background(), now, 0)
	if err != nil {
		t.Fatalf("PurgeExpiredTTL: %v", err)
	}
	if st.DocsDeleted != 1 {
		t.Fatalf("DocsDeleted=%d want 1", st.DocsDeleted)
	}
	if doc, err := col.Get([]byte("t1")); err != nil || doc != nil {
		t.Fatalf("expired bson.Timestamp doc t1 survived: doc=%q err=%v", doc, err)
	}
	if doc, err := col.Get([]byte("t2")); err != nil || doc == nil {
		t.Fatalf("fresh bson.Timestamp doc t2 missing: doc=%q err=%v", doc, err)
	}
}

func TestPartialFilterPreservesLargeInt64AcrossReopen(t *testing.T) {
	const target int64 = 9007199254740993   // 2^53 + 1
	const neighbor int64 = 9007199254740992 // 2^53

	for _, format := range b1Formats() {
		t.Run(string(format), func(t *testing.T) {
			dir := t.TempDir()
			pf := &IndexPartialFilter{
				Conditions: []IndexPartialCondition{
					{Field: "big_id", Op: IndexPartialOpEq, Value: target},
					{Field: "big_set", Op: IndexPartialOpIn, Values: []any{target}},
				},
			}

			db, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatal(err)
			}
			mgr := NewCollectionManager(db)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    "bigints",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{{
					Name:          "partial_big",
					Field:         "tag",
					ValueType:     IndexValueString,
					PartialFilter: pf,
				}},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			if err := mgr.Close(); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			// Reopen from persisted metadata and verify exact 64-bit integer precision.
			db, err = backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mgr = NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()
			col, err := mgr.OpenCollection("bigints")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}

			if _, err := col.InsertBatch(
				[][]byte{[]byte("exact"), []byte("off_by_one")},
				[][]byte{
					b1MarshalDoc(t, format, map[string]any{"_id": "exact", "tag": "hit", "big_id": target, "big_set": target}),
					b1MarshalDoc(t, format, map[string]any{"_id": "off_by_one", "tag": "hit", "big_id": neighbor, "big_set": neighbor}),
				},
			); err != nil {
				t.Fatalf("InsertBatch after reopen: %v", err)
			}

			ids, err := col.FindByIndex("partial_big", "hit")
			if err != nil {
				t.Fatalf("FindByIndex: %v", err)
			}
			if got := b1IDsToStrings(ids); !stringsSliceEqual(got, []string{"exact"}) {
				t.Fatalf("partial_big matched=%v want [exact] (neighbor %d must not match %d)", got, neighbor, target)
			}

			// Covering query with exact target PartialFilter must also match after reopen.
			res, err := col.RunCoveringIndexQuery(context.Background(), CoveringIndexQueryRequest{
				IndexName:          "partial_big",
				Kind:               CoveringIndexQueryCount,
				Lower:              IndexRangeBound{Value: "hit", Inclusive: true},
				Upper:              IndexRangeBound{Value: "hit", Inclusive: true},
				QueryPartialFilter: pf,
			})
			if err != nil || res.Count != 1 {
				t.Fatalf("covering count=%d err=%v want 1", res.Count, err)
			}
		})
	}
}

func TestCoveringIndexQueryPreservesLargeInt64(t *testing.T) {
	const vLow int64 = 9007199254740992  // 2^53
	const vHigh int64 = 9007199254740993 // 2^53 + 1

	for _, format := range b1Formats() {
		t.Run(string(format), func(t *testing.T) {
			db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mgr := NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()

			_, err = mgr.CreateCollection(&CollectionMeta{
				Name:    "big_covering",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{{
					Name:      "grp_val",
					ValueType: IndexValueBSONOrderedV2,
					Components: []IndexComponent{
						{Field: "grp", Direction: IndexDirectionAscending},
						{Field: "val", Direction: IndexDirectionAscending},
					},
				}},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("big_covering")
			if err != nil {
				t.Fatal(err)
			}

			if _, err := col.InsertBatch(
				[][]byte{[]byte("a"), []byte("b")},
				[][]byte{
					b1MarshalDoc(t, format, map[string]any{"_id": "a", "grp": vLow, "val": vLow}),
					b1MarshalDoc(t, format, map[string]any{"_id": "b", "grp": vHigh, "val": vHigh}),
				},
			); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			ctx := context.Background()

			minRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
				IndexName:       "grp_val",
				Kind:            CoveringIndexQueryMin,
				TargetComponent: 0,
			})
			if err != nil || !minRes.HasScalar || minRes.Scalar.Kind != ProjectedScalarInt64 || minRes.Scalar.Int64 != vLow {
				t.Fatalf("MIN got=%+v err=%v want int64(%d)", minRes, err, vLow)
			}

			maxRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
				IndexName:       "grp_val",
				Kind:            CoveringIndexQueryMax,
				TargetComponent: 0,
			})
			if err != nil || !maxRes.HasScalar || maxRes.Scalar.Kind != ProjectedScalarInt64 || maxRes.Scalar.Int64 != vHigh {
				t.Fatalf("MAX got=%+v err=%v want int64(%d)", maxRes, err, vHigh)
			}

			distRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
				IndexName:       "grp_val",
				Kind:            CoveringIndexQueryDistinct,
				TargetComponent: 0,
			})
			if err != nil || len(distRes.DistinctValues) != 2 || distRes.DistinctValues[0].Int64 != vLow || distRes.DistinctValues[1].Int64 != vHigh {
				t.Fatalf("DISTINCT got=%+v err=%v want [%d %d]", distRes.DistinctValues, err, vLow, vHigh)
			}

			grpRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
				IndexName:         "grp_val",
				Kind:              CoveringIndexQueryGroupBy,
				GroupByComponents: 1,
				GroupByComputeMin: true,
				GroupByComputeMax: true,
				TargetComponent:   1,
			})
			if err != nil || len(grpRes.Groups) != 2 {
				t.Fatalf("GROUP BY groups=%+v err=%v want 2 distinct groups", grpRes.Groups, err)
			}
			if grpRes.Groups[0].Keys[0].Int64 != vLow || grpRes.Groups[0].Min.Int64 != vLow || grpRes.Groups[0].Max.Int64 != vLow {
				t.Fatalf("group[0]=%+v want %d", grpRes.Groups[0], vLow)
			}
			if grpRes.Groups[1].Keys[0].Int64 != vHigh || grpRes.Groups[1].Min.Int64 != vHigh || grpRes.Groups[1].Max.Int64 != vHigh {
				t.Fatalf("group[1]=%+v want %d", grpRes.Groups[1], vHigh)
			}
		})
	}
}

func TestEvaluateIndexPredicateInSharesSingleSnapshot(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "in_snap",
		Indexes: []IndexDefinition{{
			Name:      "by_state",
			Field:     "state",
			ValueType: IndexValueString,
		}},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("in_snap")
	if err != nil {
		t.Fatal(err)
	}

	docA := b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "d1", "state": "a"})
	docB := b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "d1", "state": "b"})
	if _, err := col.Insert([]byte("d1"), docA); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Atomically swap d1 between state="a" and state="b" while EvaluateIndexPredicate
	// evaluates IN("a", "b") under a single shared MVCC snapshot. Because d1 is
	// always in either "a" or "b" at every snapshot, a single-snapshot IN scan
	// must ALWAYS observe Len()==1 (never 0 from a torn multi-snapshot read).
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		toggle := false
		for {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			nextDoc := docB
			if toggle {
				nextDoc = docA
			}
			toggle = !toggle
			if _, err := col.UpdateBatch([]UpdateBatchItem{{
				DocumentID: []byte("d1"),
				Update:     func([]byte) ([]byte, bool, error) { return nextDoc, true, nil },
			}}); err != nil {
				done <- err
				return
			}
		}
	}()

	ctx := context.Background()
	pred := IndexedScalarPredicate{
		IndexName: "by_state",
		Op:        IndexedPredicateIn,
		Values:    []any{"a", "b"},
	}
	for i := 0; i < 80; i++ {
		set, err := col.EvaluateIndexPredicate(ctx, pred)
		if err != nil {
			close(stop)
			<-done
			t.Fatalf("EvaluateIndexPredicate iter %d: %v", i, err)
		}
		if set.Len() != 1 || string(set.IDs[0]) != "d1" {
			close(stop)
			<-done
			t.Fatalf("iter %d: torn IN snapshot observed len=%d ids=%q want [d1]", i, set.Len(), set.IDs)
		}
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatalf("concurrent writer: %v", err)
	}
}

func TestQueryRowsWithIndexesTemplateV1UsesQuerySnapshot(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "tpl_snap",
		Options: CollectionOptions{
			DocumentFormat:               DocumentFormatTemplateV1,
			DisableIndexedWriteMemtables: true,
		},
		Indexes: []IndexDefinition{{
			Name:      "by_tag",
			Field:     "tag",
			ValueType: IndexValueString,
		}},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tpl_snap")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := col.Insert([]byte("d0"), b1MarshalDoc(t, DocumentFormatTemplateV1, map[string]any{
		"_id": "d0", "tag": "live", "val": int64(1),
	})); err != nil {
		t.Fatalf("Insert initial: %v", err)
	}

	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		for seq := 1; seq <= 40; seq++ {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			id := []byte(strings.Repeat("k", 1) + string(rune('a'+(seq%26))) + string(rune('0'+(seq/10))) + string(rune('0'+(seq%10))))
			extraKey := "extra_" + string(id)
			doc := b1MarshalDoc(t, DocumentFormatTemplateV1, map[string]any{
				"_id":    string(id),
				"tag":    "live",
				"val":    int64(seq + 1),
				extraKey: "shape",
			})
			if _, err := col.Insert(id, doc); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()

	ctx := context.Background()
	for i := 0; i < 60; i++ {
		res, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
			Predicates: []IndexedScalarPredicate{{
				IndexName: "by_tag",
				Op:        IndexedPredicateEq,
				Value:     "live",
			}},
			ProjectFields: []string{"tag", "val"},
		})
		if err != nil {
			close(stop)
			<-done
			t.Fatalf("QueryRowsWithIndexes iter %d failed under concurrent template creation: %v", i, err)
		}
		if len(res.Rows) == 0 {
			close(stop)
			<-done
			t.Fatalf("iter %d: expected >= 1 live row", i)
		}
		for _, row := range res.Rows {
			if string(row.Values[0].Bytes) != "live" || row.Values[1].Kind != ProjectedScalarInt64 {
				close(stop)
				<-done
				t.Fatalf("iter %d: unexpected projected row=%+v", i, row)
			}
		}
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatalf("concurrent template writer: %v", err)
	}
}

func TestCoveringIndexQueryPreservesBSONTimestampIncrement(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name:    "oplog_cov",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: []IndexDefinition{{
			Name:      "ts_val",
			ValueType: IndexValueBSONOrderedV2,
			Components: []IndexComponent{
				{Field: "ts", Direction: IndexDirectionAscending},
				{Field: "seq", Direction: IndexDirectionAscending},
			},
		}},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("oplog_cov")
	if err != nil {
		t.Fatal(err)
	}

	ts1 := bson.Timestamp{T: 100, I: 1}
	ts2 := bson.Timestamp{T: 100, I: 2}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("e1"), []byte("e2")},
		[][]byte{
			b1MarshalDoc(t, DocumentFormatBSON, map[string]any{"_id": "e1", "ts": ts1, "seq": int64(10)}),
			b1MarshalDoc(t, DocumentFormatBSON, map[string]any{"_id": "e2", "ts": ts2, "seq": int64(20)}),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	ctx := context.Background()

	minRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName:       "ts_val",
		Kind:            CoveringIndexQueryMin,
		TargetComponent: 0,
	})
	if err != nil || !minRes.HasScalar || !minRes.Scalar.IsBSONTimestamp || minRes.Scalar.TimestampT != 100 || minRes.Scalar.TimestampI != 1 {
		t.Fatalf("MIN got=%+v err=%v want T=100 I=1", minRes, err)
	}

	maxRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName:       "ts_val",
		Kind:            CoveringIndexQueryMax,
		TargetComponent: 0,
	})
	if err != nil || !maxRes.HasScalar || !maxRes.Scalar.IsBSONTimestamp || maxRes.Scalar.TimestampT != 100 || maxRes.Scalar.TimestampI != 2 {
		t.Fatalf("MAX got=%+v err=%v want T=100 I=2", maxRes, err)
	}

	distRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName:       "ts_val",
		Kind:            CoveringIndexQueryDistinct,
		TargetComponent: 0,
	})
	if err != nil || len(distRes.DistinctValues) != 2 || distRes.DistinctValues[0].TimestampI != 1 || distRes.DistinctValues[1].TimestampI != 2 {
		t.Fatalf("DISTINCT got=%+v err=%v want [(100,1) (100,2)]", distRes.DistinctValues, err)
	}

	grpRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName:         "ts_val",
		Kind:              CoveringIndexQueryGroupBy,
		GroupByComponents: 1,
		GroupByComputeMin: true,
		GroupByComputeMax: true,
		TargetComponent:   1,
	})
	if err != nil || len(grpRes.Groups) != 2 {
		t.Fatalf("GROUP BY got=%+v err=%v want 2 distinct groups", grpRes.Groups, err)
	}
	if grpRes.Groups[0].Keys[0].TimestampI != 1 || grpRes.Groups[0].Count != 1 || grpRes.Groups[0].Min.Int64 != 10 {
		t.Fatalf("group[0]=%+v want I=1 count=1 min=10", grpRes.Groups[0])
	}
	if grpRes.Groups[1].Keys[0].TimestampI != 2 || grpRes.Groups[1].Count != 1 || grpRes.Groups[1].Max.Int64 != 20 {
		t.Fatalf("group[1]=%+v want I=2 count=1 max=20", grpRes.Groups[1])
	}
}

func TestLegacyUpdateBSONSetTracksPartialFilterField(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	pf := &IndexPartialFilter{
		Conditions: []IndexPartialCondition{
			{Field: "status", Op: IndexPartialOpEq, Value: "active"},
		},
	}
	_, err = mgr.CreateCollection(&CollectionMeta{
		Name:    "accounts",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: []IndexDefinition{{
			Name:          "uniq_active_email",
			Field:         "email",
			ValueType:     IndexValueBSONOrderedV2,
			Unique:        true,
			PartialFilter: pf,
		}},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("accounts")
	if err != nil {
		t.Fatal(err)
	}

	d1 := b1MarshalDoc(t, DocumentFormatBSON, map[string]any{"_id": "a1", "email": "dup@ex.com", "status": "active"})
	d2 := b1MarshalDoc(t, DocumentFormatBSON, map[string]any{"_id": "a2", "email": "dup@ex.com", "status": "inactive"})
	if _, err := col.InsertBatch([][]byte{[]byte("a1"), []byte("a2")}, [][]byte{d1, d2}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Updating ONLY the partial-filter field ("status") on a2 to "active" must
	// trigger unique conflict against a1!
	tVal, rawVal, err := bson.MarshalValue("active")
	if err != nil {
		t.Fatal(err)
	}
	activeRaw := bson.RawValue{Type: tVal, Value: rawVal}
	if _, _, err := col.UpdateBSONSet([]byte("a2"), []BSONSetField{{Key: "status", Value: activeRaw}}); err == nil {
		t.Fatal("UpdateBSONSet toggling partial-filter field into unique conflict succeeded; want error")
	}

	// Now deactivate a1 by updating ONLY "status" to "inactive" -> must remove a1 from partial index!
	tInact, rawInact, err := bson.MarshalValue("inactive")
	if err != nil {
		t.Fatal(err)
	}
	inactiveRaw := bson.RawValue{Type: tInact, Value: rawInact}
	if _, _, err := col.UpdateBSONSet([]byte("a1"), []BSONSetField{{Key: "status", Value: inactiveRaw}}); err != nil {
		t.Fatalf("UpdateBSONSet a1 inactive: %v", err)
	}
	ids, err := col.FindByIndexValue("uniq_active_email", "dup@ex.com")
	if err != nil {
		t.Fatalf("FindByIndexValue after deactivate: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("expected 0 active entries after deactivating a1, got %q", ids)
	}

	// Now activating a2 must succeed and index a2!
	if _, _, err := col.UpdateBSONSet([]byte("a2"), []BSONSetField{{Key: "status", Value: activeRaw}}); err != nil {
		t.Fatalf("UpdateBSONSet a2 active: %v", err)
	}
	ids, err = col.FindByIndexValue("uniq_active_email", "dup@ex.com")
	if err != nil {
		t.Fatalf("FindByIndexValue after activate a2: %v", err)
	}
	if got := b1IDsToStrings(ids); !stringsSliceEqual(got, []string{"a2"}) {
		t.Fatalf("active entries=%v want [a2]", got)
	}
}

func TestCoveringIndexQueryRejectsImplicitMultiKey(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "implicit_mk",
		Options: CollectionOptions{
			DocumentFormat:          DocumentFormatJSON,
			AllowArrayValuesInIndex: true,
		},
		Indexes: []IndexDefinition{{
			Name:      "by_tag",
			Field:     "tags",
			ValueType: IndexValueString,
			MultiKey:  false,
		}},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("implicit_mk")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := col.Insert([]byte("d1"), b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "d1", "tags": []string{"a", "b"}})); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	ctx := context.Background()
	if _, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{IndexName: "by_tag", Kind: CoveringIndexQueryCount, AllowPartialOrSparse: true}); err == nil {
		t.Fatal("expected covering COUNT to fail closed when AllowArrayValuesInIndex=true")
	}
	if _, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{IndexName: "by_tag", Kind: CoveringIndexQueryGroupBy}); err == nil {
		t.Fatal("expected covering GROUP BY to fail closed when AllowArrayValuesInIndex=true")
	}
}

func TestCoveringIndexQueryPreservesObjectIDAndDecimal128(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name:    "bson_types_cov",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: []IndexDefinition{
			{Name: "by_oid", Field: "ref", ValueType: IndexValueBSONOrderedV2},
			{Name: "by_dec", Field: "amount", ValueType: IndexValueBSONOrderedV2},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bson_types_cov")
	if err != nil {
		t.Fatal(err)
	}

	oid, err := bson.ObjectIDFromHex("507f1f77bcf86cd799439011")
	if err != nil {
		t.Fatal(err)
	}
	dec1, err := bson.ParseDecimal128("1.000000000000000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	dec2, err := bson.ParseDecimal128("1.000000000000000000000000000000002")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]byte{
			b1MarshalDoc(t, DocumentFormatBSON, map[string]any{"_id": "r1", "ref": oid, "amount": dec1}),
			b1MarshalDoc(t, DocumentFormatBSON, map[string]any{"_id": "r2", "ref": oid.Hex(), "amount": dec2}),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	ctx := context.Background()

	// ObjectID vs matching hex string must produce 2 distinct values.
	oidDist, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName: "by_oid",
		Kind:      CoveringIndexQueryDistinct,
	})
	if err != nil || len(oidDist.DistinctValues) != 2 {
		t.Fatalf("ObjectID vs hex string DISTINCT got=%+v err=%v want 2 distinct values", oidDist.DistinctValues, err)
	}
	if oidDist.DistinctValues[0].IsObjectID == oidDist.DistinctValues[1].IsObjectID {
		t.Fatalf("expected one IsObjectID=true and one IsObjectID=false, got %+v", oidDist.DistinctValues)
	}

	// High-precision Decimal128 values must not collapse through float64.
	decDist, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName: "by_dec",
		Kind:      CoveringIndexQueryDistinct,
	})
	if err != nil || len(decDist.DistinctValues) != 2 {
		t.Fatalf("Decimal128 DISTINCT got=%+v err=%v want 2 distinct values", decDist.DistinctValues, err)
	}
	decMin, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName: "by_dec",
		Kind:      CoveringIndexQueryMin,
	})
	if err != nil || !decMin.HasScalar || !decMin.Scalar.IsDecimal {
		t.Fatalf("Decimal128 MIN got=%+v err=%v", decMin, err)
	}
	decMax, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName: "by_dec",
		Kind:      CoveringIndexQueryMax,
	})
	if err != nil || !decMax.HasScalar || !decMax.Scalar.IsDecimal {
		t.Fatalf("Decimal128 MAX got=%+v err=%v", decMax, err)
	}
	if decMin.Scalar.equal(decMax.Scalar) {
		t.Fatalf("Decimal128 MIN and MAX collapsed to equal values: min=%+v max=%+v", decMin.Scalar, decMax.Scalar)
	}
	if cmp, ok := compareCoveringIndexValues(decMin.Scalar, decMax.Scalar); !ok || cmp >= 0 {
		t.Fatalf("expected MIN < MAX for Decimal128, got cmp=%d ok=%v min=%q max=%q", cmp, ok, decMin.Scalar.Decimal, decMax.Scalar.Decimal)
	}
}

func TestPartialAndTTLIndexesSurviveWALReplayWithoutCheckpoint(t *testing.T) {
	dir := t.TempDir()
	expireSec := int64(60)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	pf := &IndexPartialFilter{
		Conditions: []IndexPartialCondition{
			{Field: "active", Op: IndexPartialOpEq, Value: true},
		},
	}

	db, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		CommandWAL:             true,
		Durability:             backenddb.DurabilityDurable,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	mgr := NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "wal_replay_b1",
		Indexes: []IndexDefinition{
			{Name: "ttl_ts", Field: "ts", ValueType: IndexValueBSONOrderedV2, ExpireAfterSeconds: &expireSec},
			{Name: "partial_tag", Field: "tag", ValueType: IndexValueString, PartialFilter: pf},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("wal_replay_b1")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("initial Checkpoint: %v", err)
	}
	checkpointedLSN := db.State().AppliedCommandLSN

	// Insert expired (with fractional unix seconds) + fresh docs WITHOUT Checkpoint().
	expiredFrac := float64(now.Add(-60*time.Second).Unix()) - 0.5
	freshFrac := float64(now.Add(-10*time.Second).Unix()) + 0.25
	if _, err := col.InsertBatch(
		[][]byte{[]byte("e1"), []byte("f1"), []byte("f2")},
		[][]byte{
			b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "e1", "ts": expiredFrac, "active": true, "tag": "t1"}),
			b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "f1", "ts": freshFrac, "active": true, "tag": "t1"}),
			b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "f2", "ts": freshFrac, "active": false, "tag": "t1"}),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Purge expired e1 (also without Checkpoint).
	st, err := col.PurgeExpiredTTL(context.Background(), now, 0)
	if err != nil || st.DocsDeleted != 1 {
		t.Fatalf("PurgeExpiredTTL st=%+v err=%v want 1", st, err)
	}
	if nextLSN := db.CommandWALNextLSN(); nextLSN <= checkpointedLSN+1 {
		t.Fatalf("expected uncheckpointed CommandWAL records above LSN %d, got next=%d", checkpointedLSN, nextLSN)
	}

	// Copy the live DB directory (including uncheckpointed CommandWAL) BEFORE clean Close()
	// to simulate a crash without Checkpoint/clean-close flush, then reopen the copy.
	crashDir := t.TempDir()
	if err := b1CopyDir(dir, crashDir); err != nil {
		t.Fatalf("copy live dir for crash replay: %v", err)
	}
	_ = mgr.Close()
	_ = db.Close()

	db, err = backenddb.Open(backenddb.Options{
		Dir:                    crashDir,
		CommandWAL:             true,
		Durability:             backenddb.DurabilityDurable,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("reopen crashDir: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr = NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()
	col, err = mgr.OpenCollection("wal_replay_b1")
	if err != nil {
		t.Fatal(err)
	}

	// e1 must remain deleted after WAL replay; partial_tag="t1" must contain ONLY f1.
	if doc, err := col.Get([]byte("e1")); err != nil || doc != nil {
		t.Fatalf("expired e1 reappeared after WAL replay: doc=%q err=%v", doc, err)
	}
	ids, err := col.FindByIndex("partial_tag", "t1")
	if err != nil {
		t.Fatalf("FindByIndex after WAL replay: %v", err)
	}
	if got := b1IDsToStrings(ids); !stringsSliceEqual(got, []string{"f1"}) {
		t.Fatalf("partial_tag after WAL replay=%v want [f1]", got)
	}
}

func TestCoveringLegacyDoubleAndLargeTTLNoOverflowAndArrayResidual(t *testing.T) {
	// Huge TTL (> 292 years, which would overflow time.Duration) must NOT expire fresh docs.
	hugeTTL := int64(1 << 40)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "edge_cases",
		Indexes: []IndexDefinition{
			{Name: "by_price", Field: "price", ValueType: IndexValueDouble},
			{Name: "huge_ttl", Field: "ts", ValueType: IndexValueInt64, ExpireAfterSeconds: &hugeTTL},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("edge_cases")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("p1"), []byte("p2")},
		[][]byte{
			b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "p1", "price": 12.5, "ts": now.Unix(), "tags": []string{"sale", "vip"}}),
			b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "p2", "price": 99.75, "ts": now.Unix(), "tags": []string{"regular"}}),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Huge TTL must delete 0 docs (no negative wraparound!).
	st, err := col.PurgeExpiredTTL(context.Background(), now, 0)
	if err != nil || st.DocsDeleted != 0 {
		t.Fatalf("huge TTL purged %d docs (err=%v), want 0", st.DocsDeleted, err)
	}

	// Legacy IndexValueDouble covering MIN/MAX must decode tag+8B payload accurately.
	minRes, err := col.RunCoveringIndexQuery(context.Background(), CoveringIndexQueryRequest{
		IndexName: "by_price",
		Kind:      CoveringIndexQueryMin,
	})
	if err != nil || !minRes.HasScalar || minRes.Scalar.Float64 != 12.5 {
		t.Fatalf("legacy double covering MIN=%+v err=%v want 12.5", minRes, err)
	}
	maxRes, err := col.RunCoveringIndexQuery(context.Background(), CoveringIndexQueryRequest{
		IndexName: "by_price",
		Kind:      CoveringIndexQueryMax,
	})
	if err != nil || !maxRes.HasScalar || maxRes.Scalar.Float64 != 99.75 {
		t.Fatalf("legacy double covering MAX=%+v err=%v want 99.75", maxRes, err)
	}

	// Array residual filter in QueryRowsWithIndexes must match array element "vip".
	qRes, err := col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
		Predicates: []IndexedScalarPredicate{{
			IndexName: "by_price",
			Op:        IndexedPredicateRange,
			Lower:     IndexRangeBound{Value: 0.0, Inclusive: true},
			Upper:     IndexRangeBound{Unbounded: true},
		}},
		ProjectFields: []string{"price"},
		ResidualFilter: &IndexPartialFilter{
			Conditions: []IndexPartialCondition{
				{Field: "tags", Op: IndexPartialOpEq, Value: "vip"},
			},
		},
	})
	if err != nil || len(qRes.Rows) != 1 || string(qRes.Rows[0].ID) != "p1" {
		t.Fatalf("array residual filter got rows=%+v err=%v want [p1]", qRes.Rows, err)
	}
}

func TestCoveringLegacyCountRequiresOptInAndMixedTypeMinMax(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name:    "mixed_cov",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		Indexes: []IndexDefinition{
			{Name: "by_name", Field: "name", ValueType: IndexValueString},
			{Name: "by_mixed", Field: "v", ValueType: IndexValueBSONOrderedV2},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("mixed_cov")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2"), []byte("d3")},
		[][]byte{
			b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "d1", "name": "alice", "v": int64(1)}),
			b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "d2", "v": "zzz"}),
			b1MarshalDoc(t, DocumentFormatJSON, map[string]any{"_id": "d3", "name": "bob", "v": true}),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	ctx := context.Background()

	// Unbounded COUNT on legacy string index must fail closed without AllowPartialOrSparse.
	if _, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName: "by_name",
		Kind:      CoveringIndexQueryCount,
	}); err == nil {
		t.Fatal("expected unbounded COUNT on legacy string index to fail closed without AllowPartialOrSparse")
	}

	// With AllowPartialOrSparse=true, unbounded COUNT succeeds and returns 2 (docs having "name").
	cnt, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName:            "by_name",
		Kind:                 CoveringIndexQueryCount,
		AllowPartialOrSparse: true,
	})
	if err != nil || cnt.Count != 2 {
		t.Fatalf("opt-in legacy COUNT=%d err=%v want 2", cnt.Count, err)
	}

	// Mixed-type ordered-v2 MIN/MAX: Number(1) < String("zzz") < Bool(true).
	minRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName: "by_mixed",
		Kind:      CoveringIndexQueryMin,
	})
	if err != nil || !minRes.HasScalar || minRes.Scalar.Kind != ProjectedScalarInt64 || minRes.Scalar.Int64 != 1 {
		t.Fatalf("mixed MIN=%+v err=%v want int64(1)", minRes, err)
	}
	maxRes, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{
		IndexName: "by_mixed",
		Kind:      CoveringIndexQueryMax,
	})
	if err != nil || !maxRes.HasScalar || maxRes.Scalar.Kind != ProjectedScalarBool || !maxRes.Scalar.Bool {
		t.Fatalf("mixed MAX=%+v err=%v want bool(true)", maxRes, err)
	}
}

func TestResidualDottedArrayAndDecimal128HugeExponentAndNaNGroupBy(t *testing.T) {
	// 1. Residual filter dotted path traversing intermediate array: items: [{v: "yes"}]
	for _, format := range b1Formats() {
		t.Run("residual_dotted_array/"+string(format), func(t *testing.T) {
			db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mgr := NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()

			_, err = mgr.CreateCollection(&CollectionMeta{
				Name:    "orders_arr",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{{Name: "by_k", Field: "k", ValueType: IndexValueString}},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("orders_arr")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := col.InsertBatch(
				[][]byte{[]byte("d1"), []byte("d2")},
				[][]byte{
					b1MarshalDoc(t, format, map[string]any{"_id": "d1", "k": "a", "items": []any{map[string]any{"v": "yes"}}}),
					b1MarshalDoc(t, format, map[string]any{"_id": "d2", "k": "a", "items": []any{map[string]any{"v": "no"}}}),
				},
			); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			res, err := col.QueryRowsWithIndexes(context.Background(), IndexedRowQueryRequest{
				Predicates:    []IndexedScalarPredicate{{IndexName: "by_k", Op: IndexedPredicateEq, Value: "a"}},
				ProjectFields: []string{"k"},
				ResidualFilter: &IndexPartialFilter{
					Conditions: []IndexPartialCondition{{Field: "items.v", Op: IndexPartialOpEq, Value: "yes"}},
				},
			})
			if err != nil || len(res.Rows) != 1 || string(res.Rows[0].ID) != "d1" {
				t.Fatalf("dotted array residual filter got=%+v err=%v want [d1]", res.Rows, err)
			}
		})
	}

	// 2. Decimal128 1e6000 / 1e6001 (outside float64 range) + NaN DISTINCT/GROUP BY
	t.Run("decimal128_huge_and_nan", func(t *testing.T) {
		db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		mgr := NewCollectionManager(db)
		defer func() { _ = mgr.Close() }()

		_, err = mgr.CreateCollection(&CollectionMeta{
			Name:    "huge_dec_nan",
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
			Indexes: []IndexDefinition{
				{Name: "by_huge", Field: "huge", ValueType: IndexValueBSONOrderedV2},
				{Name: "by_nan", Field: "nan", ValueType: IndexValueBSONOrderedV2},
			},
		})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("huge_dec_nan")
		if err != nil {
			t.Fatal(err)
		}

		d1, err := bson.ParseDecimal128("1e6000")
		if err != nil {
			t.Fatal(err)
		}
		d2, err := bson.ParseDecimal128("1e6001")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := col.InsertBatch(
			[][]byte{[]byte("h1"), []byte("h2")},
			[][]byte{
				b1MarshalDoc(t, DocumentFormatBSON, map[string]any{"_id": "h1", "huge": d1, "nan": math.NaN()}),
				b1MarshalDoc(t, DocumentFormatBSON, map[string]any{"_id": "h2", "huge": d2, "nan": math.NaN()}),
			},
		); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		ctx := context.Background()
		distHuge, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{IndexName: "by_huge", Kind: CoveringIndexQueryDistinct})
		if err != nil || len(distHuge.DistinctValues) != 2 {
			t.Fatalf("huge Decimal128 DISTINCT got=%+v err=%v want 2", distHuge.DistinctValues, err)
		}
		minHuge, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{IndexName: "by_huge", Kind: CoveringIndexQueryMin})
		if err != nil || !minHuge.HasScalar {
			t.Fatalf("huge Decimal128 MIN=%+v err=%v", minHuge, err)
		}
		maxHuge, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{IndexName: "by_huge", Kind: CoveringIndexQueryMax})
		if err != nil || !maxHuge.HasScalar || minHuge.Scalar.equal(maxHuge.Scalar) {
			t.Fatalf("huge Decimal128 MIN=%+v MAX=%+v err=%v", minHuge, maxHuge, err)
		}
		if cmp, ok := compareCoveringIndexValues(minHuge.Scalar, maxHuge.Scalar); !ok || cmp >= 0 {
			t.Fatalf("expected 1e6000 < 1e6001, got cmp=%d ok=%v", cmp, ok)
		}

		distNaN, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{IndexName: "by_nan", Kind: CoveringIndexQueryDistinct})
		if err != nil || len(distNaN.DistinctValues) != 1 || !math.IsNaN(distNaN.DistinctValues[0].Float64) {
			t.Fatalf("NaN DISTINCT got=%+v err=%v want 1 NaN", distNaN.DistinctValues, err)
		}
		grpNaN, err := col.RunCoveringIndexQuery(ctx, CoveringIndexQueryRequest{IndexName: "by_nan", Kind: CoveringIndexQueryGroupBy, GroupByComponents: 1})
		if err != nil || len(grpNaN.Groups) != 1 || grpNaN.Groups[0].Count != 2 {
			t.Fatalf("NaN GROUP BY got=%+v err=%v want 1 group of count 2", grpNaN.Groups, err)
		}
	})
}

func TestOrderedV2MultiKeyDottedIntermediateArrayAcrossFormats(t *testing.T) {
	for _, format := range b1Formats() {
		t.Run(string(format), func(t *testing.T) {
			db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mgr := NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()

			_, err = mgr.CreateCollection(&CollectionMeta{
				Name:    "nested_arr_mk",
				Options: CollectionOptions{DocumentFormat: format},
				Indexes: []IndexDefinition{{
					Name:      "items_v",
					Field:     "items.v",
					ValueType: IndexValueBSONOrderedV2,
					MultiKey:  true,
				}},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("nested_arr_mk")
			if err != nil {
				t.Fatal(err)
			}

			if _, err := col.InsertBatch(
				[][]byte{[]byte("d1"), []byte("d2")},
				[][]byte{
					b1MarshalDoc(t, format, map[string]any{"_id": "d1", "items": []any{map[string]any{"v": "yes"}, map[string]any{"v": "maybe"}}}),
					b1MarshalDoc(t, format, map[string]any{"_id": "d2", "items": []any{map[string]any{"v": "no"}}}),
				},
			); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			ids, err := col.FindByIndexValue("items_v", "yes")
			if err != nil {
				t.Fatalf("FindByIndexValue: %v", err)
			}
			if got := b1IDsToStrings(ids); !stringsSliceEqual(got, []string{"d1"}) {
				t.Fatalf("items.v=yes got=%v want [d1]", got)
			}
		})
	}
}

func TestCodeRabbitEdgeCaseRegressions(t *testing.T) {
	// 5. parseCanonicalDecimalInt64 must reject huge overflowing/underflowing exponents cleanly without panic.
	for _, bad := range []string{"1e9223372036854775807", "1e-9223372036854775808", "100e18", "9223372036854775808e0"} {
		if _, ok := parseCanonicalDecimalInt64(bad); ok {
			t.Fatalf("parseCanonicalDecimalInt64(%q) unexpectedly succeeded", bad)
		}
	}
	if v, ok := parseCanonicalDecimalInt64("9007199254740993e0"); !ok || v != 9007199254740993 {
		t.Fatalf("parseCanonicalDecimalInt64(9007199254740993e0)=(%d,%v) want (9007199254740993,true)", v, ok)
	}
	if v, ok := parseCanonicalDecimalInt64("-9223372036854775808e0"); !ok || v != math.MinInt64 {
		t.Fatalf("parseCanonicalDecimalInt64(MinInt64)=(%d,%v) want (%d,true)", v, ok, math.MinInt64)
	}

	// 6. toPartialScalar exact integral json.Number ("9007199254740993e0") -> exact int64.
	sv, ok := toPartialScalar(json.Number("9007199254740993e0"))
	if !ok || sv.kind != partialScalarInt64 || sv.i64 != 9007199254740993 {
		t.Fatalf("toPartialScalar(9007199254740993e0)=(%+v,%v) want int64(9007199254740993)", sv, ok)
	}

	// 7. matchesBSON array ne parity with JSON on unconvertible elements (embedded documents).
	pf, err := compilePartialFilter(&IndexPartialFilter{
		Conditions: []IndexPartialCondition{{Field: "tags", Op: IndexPartialOpNe, Value: "blue"}},
	})
	if err != nil {
		t.Fatalf("compilePartialFilter: %v", err)
	}
	bsonDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "1"}, {Key: "tags", Value: bson.A{bson.D{{Key: "k", Value: int32(1)}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if matched, err := pf.matchesBSON(bsonDoc); err != nil || !matched {
		t.Fatalf("matchesBSON array ne embedded doc matched=%v err=%v want true", matched, err)
	}

	// 8. Concurrent StopTTLSweeper calls both wait cleanly for the worker to exit.
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	if err := mgr.StartTTLSweeper(10 * time.Millisecond); err != nil {
		t.Fatalf("StartTTLSweeper: %v", err)
	}
	done1 := make(chan struct{})
	done2 := make(chan struct{})
	go func() {
		mgr.StopTTLSweeper()
		close(done1)
	}()
	go func() {
		mgr.StopTTLSweeper()
		close(done2)
	}()
	<-done1
	<-done2
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
}

func TestResidualFilterExactLargeInt64ExponentNotation(t *testing.T) {
	const exact int64 = 9007199254740993
	const rounded int64 = 9007199254740992

	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name:    "exp_residual",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		Indexes: []IndexDefinition{{Name: "by_x", Field: "x", ValueType: IndexValueInt64}},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("exp_residual")
	if err != nil {
		t.Fatal(err)
	}

	rawDoc := []byte(`{"_id":"d1","x":1,"n":9007199254740993e0}`)
	if _, err := col.Insert([]byte("d1"), rawDoc); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	ctx := context.Background()
	runQuery := func(op IndexPartialOp, val int64) int {
		t.Helper()
		res, err := col.QueryRowsWithIndexes(ctx, IndexedRowQueryRequest{
			Predicates:    []IndexedScalarPredicate{{IndexName: "by_x", Op: IndexedPredicateEq, Value: int64(1)}},
			ProjectFields: []string{"x"},
			ResidualFilter: &IndexPartialFilter{
				Conditions: []IndexPartialCondition{{Field: "n", Op: op, Value: val}},
			},
		})
		if err != nil {
			t.Fatalf("QueryRowsWithIndexes(%s %d): %v", op, val, err)
		}
		return len(res.Rows)
	}

	if got := runQuery(IndexPartialOpEq, exact); got != 1 {
		t.Fatalf("n == %d matched %d rows, want 1", exact, got)
	}
	if got := runQuery(IndexPartialOpEq, rounded); got != 0 {
		t.Fatalf("n == %d matched %d rows, want 0 (must not false-positive via float64 rounding)", rounded, got)
	}
	if got := runQuery(IndexPartialOpGt, rounded); got != 1 {
		t.Fatalf("n > %d matched %d rows, want 1", rounded, got)
	}
	if got := runQuery(IndexPartialOpLt, exact); got != 0 {
		t.Fatalf("n < %d matched %d rows, want 0", exact, got)
	}
	if got := runQuery(IndexPartialOpNe, exact); got != 0 {
		t.Fatalf("n != %d matched %d rows, want 0", exact, got)
	}
	if got := runQuery(IndexPartialOpNe, rounded); got != 1 {
		t.Fatalf("n != %d matched %d rows, want 1", rounded, got)
	}
}

func TestNativeTemplateV1CompoundMultiKeyCapacityBound(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	meta := CollectionMeta{
		Name:    "tpl_mk_cap",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
		Indexes: []IndexDefinition{{
			Name:      "fixed_nums",
			ValueType: IndexValueBSONOrderedV2,
			MultiKey:  true,
			Components: []IndexComponent{
				{Field: "fixed", Direction: IndexDirectionAscending},
				{Field: "nums", Direction: IndexDirectionAscending},
			},
		}},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tpl_mk_cap")
	if err != nil {
		t.Fatal(err)
	}

	nums := make([]int64, 128)
	for i := range nums {
		nums[i] = int64(i + 1)
	}
	fixedStr := strings.Repeat("x", 512)
	inputDoc := b1MarshalDoc(t, DocumentFormatTemplateV1, map[string]any{
		"_id":   "big1",
		"fixed": fixedStr,
		"nums":  nums,
	})
	if _, err := col.Insert([]byte("big1"), inputDoc); err != nil {
		t.Fatalf("Insert template-v1 compound multikey doc: %v", err)
	}

	// Read back stored binary template-v1 document (which has no JSON commas)
	// and verify nativeJSONDocumentEncodedCapacity >= actual encoded index state size.
	storedDoc, err := col.Get([]byte("big1"))
	if err != nil || len(storedDoc) == 0 {
		t.Fatalf("Get stored template-v1 doc: len=%d err=%v", len(storedDoc), err)
	}
	if bytes.Count(storedDoc, []byte{44}) > 4 {
		t.Fatalf("expected binary template-v1 stored doc with minimal commas, got %d commas", bytes.Count(storedDoc, []byte{44}))
	}
	capBound, err := nativeJSONDocumentEncodedCapacity(storedDoc, meta)
	if err != nil {
		t.Fatalf("nativeJSONDocumentEncodedCapacity: %v", err)
	}
	minActual := len(nums) * len(fixedStr)
	if capBound < minActual {
		t.Fatalf("nativeJSONDocumentEncodedCapacity=%d < actual compound multikey state size >= %d", capBound, minActual)
	}
}

func b1CopyDir(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if d.Name() == "LOCK" || strings.HasSuffix(d.Name(), ".lock") {
			return nil
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
}

func TestCodeRabbitRound2Regressions(t *testing.T) {
	u1 := uint64(math.MaxInt64) + 1
	u2 := uint64(math.MaxInt64) + 2
	_, k1, err := appendAnyIndexKeyComponentV2(nil, u1, true)
	if err != nil {
		t.Fatalf("encode u1: %v", err)
	}
	_, k2, err := appendAnyIndexKeyComponentV2(nil, u2, true)
	if err != nil {
		t.Fatalf("encode u2: %v", err)
	}
	if bytes.Compare(k1, k2) >= 0 {
		t.Fatalf("expected u1 < u2 in v2 key order")
	}

	if v, ok := parseCanonicalDecimalInt64("9007199254740993.000000000000000000"); !ok || v != 9007199254740993 {
		t.Fatalf("parseCanonicalDecimalInt64 trailing zeros=(%d,%v) want (9007199254740993,true)", v, ok)
	}
	if _, ok := parseCanonicalDecimalInt64("1.50"); ok {
		t.Fatal("parseCanonicalDecimalInt64(1.50) unexpectedly succeeded")
	}

	var cond IndexPartialCondition
	if err := json.Unmarshal([]byte(`{"field":"n","op":"in","values":[9007199254740993e0,9007199254740993.0]}`), &cond); err != nil {
		t.Fatalf("UnmarshalJSON: %v", err)
	}
	for i, v := range cond.Values {
		iv, ok := v.(int64)
		if !ok || iv != 9007199254740993 {
			t.Fatalf("Values[%d]=%T(%v) want int64(9007199254740993)", i, v, v)
		}
	}

	normVal, err := normalizePartialFilterScalar(float64(1000000000000000128))
	if err != nil {
		t.Fatalf("normalizePartialFilterScalar: %v", err)
	}
	if iv, ok := normVal.(int64); !ok || iv != 1000000000000000128 {
		t.Fatalf("normVal=%T(%v) want int64(1000000000000000128)", normVal, normVal)
	}

	cutoff := time.Unix(1700000000, 0).UTC()
	dAfter, _ := bson.ParseDecimal128("1700000000.000000100")
	dExact, _ := bson.ParseDecimal128("1700000000.000000000")
	if ttlCoveringValueExpiredAtCutoff(CoveringIndexValue{Kind: ProjectedScalarFloat64, IsDecimal: true, Decimal: dAfter.String()}, cutoff) {
		t.Fatal("Decimal128 1700000000.000000100 erroneously expired at cutoff 1700000000")
	}
	if !ttlCoveringValueExpiredAtCutoff(CoveringIndexValue{Kind: ProjectedScalarFloat64, IsDecimal: true, Decimal: dExact.String()}, cutoff) {
		t.Fatal("Decimal128 1700000000.000000000 did not expire at cutoff 1700000000")
	}

	tDbl, bDbl, _ := bson.MarshalValue(float64(100000000000.0))
	tInt, bInt, _ := bson.MarshalValue(int64(100000000000))
	if bsonRawValueTTLExpiredAtCutoff(bson.RawValue{Type: tDbl, Value: bDbl}, cutoff) {
		t.Fatal("BSON double 100000000000.0 erroneously expired")
	}
	if !bsonRawValueTTLExpiredAtCutoff(bson.RawValue{Type: tInt, Value: bInt}, cutoff) {
		t.Fatal("BSON int64 100000000000 did not expire")
	}

	if _, ok := ttlCutoffTime(time.Unix(-10, 0).UTC(), math.MaxInt64); ok {
		t.Fatal("expected ttlCutoffTime underflow to return ok=false")
	}
}
