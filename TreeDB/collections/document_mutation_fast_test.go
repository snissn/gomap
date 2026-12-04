package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

func openTestCollectionManagerForProfile(t testing.TB, profile treedb.Profile) (*CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsFor(profile, t.TempDir())
	opts.ValueLog.PointerThreshold = 128
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open db (%s): %v", profile, err)
	}
	d, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("native backend (%s): %v", profile, err)
	}
	mgr := NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = owner.Close()
	}
}

func TestMutateByFilterIndexedBufferedFastPathProfilesAndFormats(t *testing.T) {
	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "no_wal_fast", profile: treedb.ProfileNoWALFast},
		{name: "command_wal_relaxed", profile: treedb.ProfileCommandWALRelaxed},
	}
	formats := []struct {
		name   string
		format DocumentFormat
	}{
		{name: "bson", format: DocumentFormatBSON},
		{name: "json", format: DocumentFormatJSON},
		{name: "template_v1", format: DocumentFormatTemplateV1},
	}

	for _, pf := range profiles {
		for _, fm := range formats {
			t.Run(pf.name+"/"+fm.name, func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForProfile(t, pf.profile)
				defer cleanup()

				meta := &CollectionMeta{
					Name: "items",
					Options: CollectionOptions{
						DocumentFormat:        fm.format,
						BufferedIndexedWrites: true,
					},
					Indexes: []IndexDefinition{
						{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
					},
				}
				if _, err := mgr.CreateCollection(meta); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("items")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				const docsPerAge = 8
				const ages = 4
				ids := make([][]byte, 0, docsPerAge*ages)
				docs := make([][]byte, 0, docsPerAge*ages)
				for a := 0; a < ages; a++ {
					for j := 0; j < docsPerAge; j++ {
						id := fmt.Sprintf("doc-%d-%d", a, j)
						ids = append(ids, []byte(id))
						docs = append(docs, encodeTestDocForFormat(t, fm.format, fmt.Sprintf(`{"_id":%q,"age":%d,"tag":0}`, id, 20+a)))
					}
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}
				if err := col.Flush(); err != nil {
					t.Fatalf("Flush after seed: %v", err)
				}

				ctx := context.Background()
				// Two consecutive multi-updates on distinct age buckets.
				// In no_wal_fast, the second MutateByFilter must stay buffered in
				// writeDomain rather than forcing a full B-Tree flush before planning.
				for round := 0; round < 2; round++ {
					age := int64(20 + round)
					res, err := col.MutateByFilter(ctx, DocumentFilter{
						Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(age)}},
					}, DocumentMutation{
						Ops: []FieldMutation{{Op: FieldOpSet, Path: "tag", Value: FieldInt64(100 + int64(round))}},
					}, MutateByFilterOptions{Multi: true})
					if err != nil {
						t.Fatalf("MutateByFilter round %d: %v", round, err)
					}
					if res.MatchedCount != docsPerAge || res.ModifiedCount != docsPerAge {
						t.Fatalf("round %d result=%+v, want matched=%d modified=%d", round, res, docsPerAge, docsPerAge)
					}
				}

				if pf.profile == treedb.ProfileNoWALFast && col.writeDomain != nil {
					col.writeDomain.mu.RLock()
					bufferedCount := col.writeDomain.count
					col.writeDomain.mu.RUnlock()
					if bufferedCount < 2*docsPerAge {
						t.Fatalf("expected buffered writeDomain accumulation across MutateByFilter rounds in no_wal_fast, got count=%d want>=%d", bufferedCount, 2*docsPerAge)
					}
				}

				// Verify mutations are visible before and after Flush.
				for _, doFlush := range []bool{false, true} {
					if doFlush {
						if err := col.Flush(); err != nil {
							t.Fatalf("Flush: %v", err)
						}
					}
					for round := 0; round < 2; round++ {
						for j := 0; j < docsPerAge; j++ {
							id := fmt.Sprintf("doc-%d-%d", round, j)
							raw, err := col.Get([]byte(id))
							if err != nil {
								t.Fatalf("Get(%s) flush=%v: %v", id, doFlush, err)
							}
							m := decodeTestDocToMap(t, col, fm.format, raw)
							gotTag, _ := m["tag"].(float64)
							if int(gotTag) != 100+round {
								t.Fatalf("doc %s flush=%v tag=%v want %d", id, doFlush, m["tag"], 100+round)
							}
						}
					}
				}
			})
		}
	}
}

func TestMutateByFilterSecondaryUniqueIndexFallback(t *testing.T) {
	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "no_wal_fast", profile: treedb.ProfileNoWALFast},
		{name: "command_wal_relaxed", profile: treedb.ProfileCommandWALRelaxed},
	}
	formats := []struct {
		name   string
		format DocumentFormat
	}{
		{name: "bson", format: DocumentFormatBSON},
		{name: "json", format: DocumentFormatJSON},
		{name: "template_v1", format: DocumentFormatTemplateV1},
	}

	for _, pf := range profiles {
		for _, fm := range formats {
			t.Run(pf.name+"/"+fm.name, func(t *testing.T) {
				mgr, cleanup := openTestCollectionManagerForProfile(t, pf.profile)
				defer cleanup()

				meta := &CollectionMeta{
					Name: "users",
					Options: CollectionOptions{
						DocumentFormat:        fm.format,
						BufferedIndexedWrites: true,
					},
					Indexes: []IndexDefinition{
						{Name: "group_1", Field: "group", ValueType: IndexValueBSONOrderedV2},
						{Name: "email_unique", Field: "email", ValueType: IndexValueBSONOrderedV2, Unique: true},
					},
				}
				if _, err := mgr.CreateCollection(meta); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("users")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				ids := [][]byte{[]byte("u1"), []byte("u2"), []byte("u3")}
				docs := [][]byte{
					encodeTestDocForFormat(t, fm.format, `{"_id":"u1","group":"a","email":"a@example.com","tag":1}`),
					encodeTestDocForFormat(t, fm.format, `{"_id":"u2","group":"a","email":"b@example.com","tag":1}`),
					encodeTestDocForFormat(t, fm.format, `{"_id":"u3","group":"b","email":"c@example.com","tag":1}`),
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}

				ctx := context.Background()
				// 1. Non-unique field update on a collection with a unique index:
				// must succeed via UpdateBatchIfNoSecondaryUniqueIndexChanges.
				res, err := col.MutateByFilter(ctx, DocumentFilter{
					Predicates: []FieldPredicate{{Field: "group", Op: FilterOpEq, Value: FieldString("a")}},
				}, DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "tag", Value: FieldInt64(2)}},
				}, MutateByFilterOptions{Multi: true})
				if err != nil {
					t.Fatalf("non-unique field MutateByFilter: %v", err)
				}
				if res.MatchedCount != 2 || res.ModifiedCount != 2 {
					t.Fatalf("non-unique update res=%+v want matched=2 modified=2", res)
				}

				// 2. Unique field update to a new unique value (1 matching doc):
				// must fall back cleanly to UpdateBatch and succeed.
				res, err = col.MutateByFilter(ctx, DocumentFilter{
					Predicates: []FieldPredicate{{Field: "group", Op: FilterOpEq, Value: FieldString("b")}},
				}, DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "email", Value: FieldString("c2@example.com")}},
				}, MutateByFilterOptions{Multi: true})
				if err != nil {
					t.Fatalf("unique field MutateByFilter (distinct): %v", err)
				}
				if res.MatchedCount != 1 || res.ModifiedCount != 1 {
					t.Fatalf("unique distinct update res=%+v want matched=1 modified=1", res)
				}

				raw, err := col.Get([]byte("u3"))
				if err != nil {
					t.Fatalf("Get(u3): %v", err)
				}
				m := decodeTestDocToMap(t, col, fm.format, raw)
				if m["email"] != "c2@example.com" {
					t.Fatalf("u3 email=%v want c2@example.com", m["email"])
				}

				// 3. Unique field update that creates a duplicate across 2 docs:
				// must fall back cleanly to UpdateBatch and fail with ErrUniqueIndexConflict.
				_, err = col.MutateByFilter(ctx, DocumentFilter{
					Predicates: []FieldPredicate{{Field: "group", Op: FilterOpEq, Value: FieldString("a")}},
				}, DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "email", Value: FieldString("dup@example.com")}},
				}, MutateByFilterOptions{Multi: true})
				if !errors.Is(err, ErrUniqueIndexConflict) {
					t.Fatalf("unique duplicate MutateByFilter err=%v want ErrUniqueIndexConflict", err)
				}
			})
		}
	}
}

func TestMutateByFilterNoWALFastConcurrentRace(t *testing.T) {
	mgr, cleanup := openTestCollectionManagerForProfile(t, treedb.ProfileNoWALFast)
	defer cleanup()

	meta := &CollectionMeta{
		Name: "concurrent_items",
		Options: CollectionOptions{
			DocumentFormat:        DocumentFormatBSON,
			BufferedIndexedWrites: true,
		},
		Indexes: []IndexDefinition{
			{Name: "bucket_1", Field: "bucket", ValueType: IndexValueBSONOrderedV2},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("concurrent_items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const buckets = 4
	const perBucket = 6
	ids := make([][]byte, 0, buckets*perBucket)
	docs := make([][]byte, 0, buckets*perBucket)
	for b := 0; b < buckets; b++ {
		for j := 0; j < perBucket; j++ {
			id := fmt.Sprintf("b%d-d%d", b, j)
			ids = append(ids, []byte(id))
			docs = append(docs, encodeTestDocForFormat(t, DocumentFormatBSON, fmt.Sprintf(`{"_id":%q,"bucket":%d,"v":0}`, id, b)))
		}
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, buckets)
	for b := 0; b < buckets; b++ {
		bucket := int64(b)
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			for i := 0; i < 8; i++ {
				res, err := col.MutateByFilter(ctx, DocumentFilter{
					Predicates: []FieldPredicate{{Field: "bucket", Op: FilterOpEq, Value: FieldInt64(bucket)}},
				}, DocumentMutation{
					Ops: []FieldMutation{{Op: FieldOpSet, Path: "v", Value: FieldInt64(int64(i + 1))}},
				}, MutateByFilterOptions{Multi: true})
				if err != nil {
					errCh <- fmt.Errorf("bucket %d iter %d: %w", bucket, i, err)
					return
				}
				if res.MatchedCount != perBucket {
					errCh <- fmt.Errorf("bucket %d iter %d matched=%d want %d", bucket, i, res.MatchedCount, perBucket)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkMutateByFilterIndexedModes(b *testing.B) {
	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "no_wal_fast", profile: treedb.ProfileNoWALFast},
		{name: "command_wal_relaxed", profile: treedb.ProfileCommandWALRelaxed},
	}
	formats := []struct {
		name   string
		format DocumentFormat
	}{
		{name: "bson", format: DocumentFormatBSON},
		{name: "json", format: DocumentFormatJSON},
		{name: "template_v1", format: DocumentFormatTemplateV1},
	}

	for _, fm := range formats {
		for _, pf := range profiles {
			b.Run(fm.name+"/"+pf.name, func(b *testing.B) {
				mgr, cleanup := openTestCollectionManagerForProfile(b, pf.profile)
				defer cleanup()

				meta := &CollectionMeta{
					Name: "bench_items",
					Options: CollectionOptions{
						DocumentFormat:        fm.format,
						BufferedIndexedWrites: true,
					},
					Indexes: []IndexDefinition{
						{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
					},
				}
				if _, err := mgr.CreateCollection(meta); err != nil {
					b.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("bench_items")
				if err != nil {
					b.Fatalf("OpenCollection: %v", err)
				}

				const totalDocs = 600
				const ageBuckets = 60
				ids := make([][]byte, 0, totalDocs)
				docs := make([][]byte, 0, totalDocs)
				for i := 0; i < totalDocs; i++ {
					id := fmt.Sprintf("doc-%04d", i)
					age := 18 + (i % ageBuckets)
					ids = append(ids, []byte(id))
					docs = append(docs, encodeTestDocForFormat(b, fm.format, fmt.Sprintf(`{"_id":%q,"age":%d,"tier1_batch_tag":0}`, id, age)))
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					b.Fatalf("InsertBatch: %v", err)
				}
				if err := col.Flush(); err != nil {
					b.Fatalf("Flush: %v", err)
				}

				ctx := context.Background()
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					age := int64(18 + (i % ageBuckets))
					res, err := col.MutateByFilter(ctx, DocumentFilter{
						Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(age)}},
					}, DocumentMutation{
						Ops: []FieldMutation{{Op: FieldOpSet, Path: "tier1_batch_tag", Value: FieldInt64(int64(i + 1))}},
					}, MutateByFilterOptions{Multi: true})
					if err != nil {
						b.Fatalf("MutateByFilter: %v", err)
					}
					if res.MatchedCount != totalDocs/ageBuckets {
						b.Fatalf("matched=%d want %d", res.MatchedCount, totalDocs/ageBuckets)
					}
				}
			})
		}
	}
}
