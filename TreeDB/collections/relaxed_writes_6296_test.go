package collections

import (
	"context"
	"fmt"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
)

type relaxedBenchProfile struct {
	name       string
	commandWAL bool
	durability backenddb.DurabilityMode
}

var relaxedBenchProfiles = []relaxedBenchProfile{
	{name: "no_wal_fast", commandWAL: false, durability: backenddb.DurabilityWALOffRelaxed},
	{name: "command_wal_relaxed", commandWAL: true, durability: backenddb.DurabilityWALOnRelaxed},
}

func openRelaxedBenchManager(tb testing.TB, profile relaxedBenchProfile) (*CollectionManager, func()) {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        tb.TempDir(),
		CommandWAL: profile.commandWAL,
		Durability: profile.durability,
	})
	if err != nil {
		tb.Fatalf("backenddb.Open(%s): %v", profile.name, err)
	}
	mgr := NewCollectionManager(db)
	return mgr, func() {
		_ = mgr.Close()
		_ = db.Close()
	}
}

func BenchmarkFindAndModifyRemoveSortRelaxed(b *testing.B) {
	const numDocs = 200
	ctx := context.Background()
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}
	req := FindAndModifyRequest{
		Sort:   &FindAndModifySort{Field: "priority", Descending: false},
		Remove: true,
	}

	for _, profile := range relaxedBenchProfiles {
		for _, format := range formats {
			b.Run(profile.name+"/"+string(format), func(b *testing.B) {
				mgr, cleanup := openRelaxedBenchManager(b, profile)
				defer func() {
					b.StopTimer()
					cleanup()
				}()

				colName := fmt.Sprintf("bench_fam_remove_sort_%s_%s", profile.name, format)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name:    colName,
					Options: CollectionOptions{DocumentFormat: format},
				}); err != nil {
					b.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection(colName)
				if err != nil {
					b.Fatalf("OpenCollection: %v", err)
				}

				seedIDs := make([][]byte, numDocs)
				seedDocs := make([][]byte, numDocs)
				for i := 0; i < numDocs; i++ {
					id := fmt.Sprintf("q-%04d", i)
					rawJSON := fmt.Sprintf(`{"_id":%q,"priority":%d}`, id, numDocs-i)
					seedIDs[i] = []byte(id)
					seedDocs[i] = encodeTestDocForFormat(b, format, rawJSON)
				}

				seedQueue := func() {
					if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
						b.Fatalf("InsertBatch seed: %v", err)
					}
				}
				seedQueue()
				remaining := numDocs

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if remaining == 0 {
						b.StopTimer()
						seedQueue()
						remaining = numDocs
						b.StartTimer()
					}
					res, err := col.FindAndModify(ctx, req)
					if err != nil || !res.Found {
						b.Fatalf("FindAndModify(iter=%d) = (%+v, %v), want Found=true", i, res, err)
					}
					remaining--
				}
			})
		}
	}
}

func BenchmarkTemplateV1RelaxedInsertBatch(b *testing.B) {
	const batchSize = 100
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}

	for _, profile := range relaxedBenchProfiles {
		for _, format := range formats {
			b.Run(profile.name+"/"+string(format)+"/2idx_raw", func(b *testing.B) {
				mgr, cleanup := openRelaxedBenchManager(b, profile)
				defer func() {
					b.StopTimer()
					cleanup()
				}()

				colName := fmt.Sprintf("bench_insert_%s_%s", profile.name, format)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name: colName,
					Options: CollectionOptions{
						DocumentFormat:        format,
						BufferedIndexedWrites: true,
					},
					Indexes: []IndexDefinition{
						{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
						{Name: "region_1", Field: "region", ValueType: IndexValueBSONOrderedV2},
					},
				}); err != nil {
					b.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection(colName)
				if err != nil {
					b.Fatalf("OpenCollection: %v", err)
				}

				regions := []string{"us-east", "us-west", "eu-west", "ap-south"}
				ids := make([][]byte, batchSize)
				docs := make([][]byte, batchSize)
				seq := 0

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					for j := 0; j < batchSize; j++ {
						id := fmt.Sprintf("doc-%08d", seq)
						rawJSON := fmt.Sprintf(`{"_id":%q,"age":%d,"region":%q,"score":%d,"payload":"0123456789abcdef0123456789abcdef"}`,
							id, 18+(seq%60), regions[seq%len(regions)], seq*3)
						ids[j] = []byte(id)
						docs[j] = encodeTestDocForFormat(b, format, rawJSON)
						seq++
					}
					b.StartTimer()
					if _, err := col.InsertBatch(ids, docs); err != nil {
						b.Fatalf("InsertBatch: %v", err)
					}
				}
			})
		}
	}
}

func BenchmarkTemplateV1RelaxedUpdateIndexed(b *testing.B) {
	const numDocs = 2000
	ctx := context.Background()
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}

	for _, profile := range relaxedBenchProfiles {
		for _, format := range formats {
			b.Run(profile.name+"/"+string(format)+"/update_many_indexed", func(b *testing.B) {
				mgr, cleanup := openRelaxedBenchManager(b, profile)
				defer func() {
					b.StopTimer()
					cleanup()
				}()

				colName := fmt.Sprintf("bench_upd_many_%s_%s", profile.name, format)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name: colName,
					Options: CollectionOptions{
						DocumentFormat:        format,
						BufferedIndexedWrites: true,
					},
					Indexes: []IndexDefinition{
						{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
						{Name: "region_1", Field: "region", ValueType: IndexValueBSONOrderedV2},
					},
				}); err != nil {
					b.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection(colName)
				if err != nil {
					b.Fatalf("OpenCollection: %v", err)
				}

				regions := []string{"us-east", "us-west", "eu-west", "ap-south"}
				ids := make([][]byte, numDocs)
				docs := make([][]byte, numDocs)
				for i := 0; i < numDocs; i++ {
					id := fmt.Sprintf("doc-%06d", i)
					rawJSON := fmt.Sprintf(`{"_id":%q,"age":%d,"region":%q,"tier1_batch_tag":0,"tier1_min":1000,"tier1_max":0,"payload":"0123456789abcdef"}`,
						id, 18+(i%60), regions[i%len(regions)])
					ids[i] = []byte(id)
					docs[i] = encodeTestDocForFormat(b, format, rawJSON)
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					b.Fatalf("InsertBatch: %v", err)
				}

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					age := int64(18 + (i % 60))
					res, err := col.MutateByFilter(ctx,
						DocumentFilter{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(age)}}},
						DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "tier1_batch_tag", Value: FieldInt64(int64(i + 1))}}},
						MutateByFilterOptions{Multi: true},
					)
					if err != nil || res.MatchedCount == 0 {
						b.Fatalf("MutateByFilter(age=%d) = (%+v, %v)", age, res, err)
					}
				}
			})

			b.Run(profile.name+"/"+string(format)+"/update_extended", func(b *testing.B) {
				mgr, cleanup := openRelaxedBenchManager(b, profile)
				defer func() {
					b.StopTimer()
					cleanup()
				}()

				colName := fmt.Sprintf("bench_upd_ext_%s_%s", profile.name, format)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name: colName,
					Options: CollectionOptions{
						DocumentFormat:        format,
						BufferedIndexedWrites: true,
					},
					Indexes: []IndexDefinition{
						{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
						{Name: "region_1", Field: "region", ValueType: IndexValueBSONOrderedV2},
					},
				}); err != nil {
					b.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection(colName)
				if err != nil {
					b.Fatalf("OpenCollection: %v", err)
				}

				regions := []string{"us-east", "us-west", "eu-west", "ap-south"}
				ids := make([][]byte, numDocs)
				docs := make([][]byte, numDocs)
				for i := 0; i < numDocs; i++ {
					id := fmt.Sprintf("doc-%06d", i)
					rawJSON := fmt.Sprintf(`{"_id":%q,"age":%d,"region":%q,"tier1_min":1000,"tier1_max":0,"payload":"0123456789abcdef"}`,
						id, 18+(i%60), regions[i%len(regions)])
					ids[i] = []byte(id)
					docs[i] = encodeTestDocForFormat(b, format, rawJSON)
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					b.Fatalf("InsertBatch: %v", err)
				}

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					id := ids[(i*53)%numDocs]
					res, err := col.MutateDocument(id, DocumentMutation{
						Ops: []FieldMutation{
							{Op: FieldOpMin, Path: "tier1_min", Value: FieldInt64(int64(1000 - (i % 500)))},
							{Op: FieldOpMax, Path: "tier1_max", Value: FieldInt64(int64(i % 500))},
							{Op: FieldOpCurrentDate, Path: "tier1_ts"},
						},
					}, MutateOptions{})
					if err != nil || res.MatchedCount != 1 {
						b.Fatalf("MutateDocument = (%+v, %v)", res, err)
					}
				}
			})
		}
	}
}

func TestRelaxedBufferedDeleteAndFindAndModifyCrashRecovery(t *testing.T) {
	ctx := context.Background()
	formats := []DocumentFormat{DocumentFormatBSON, DocumentFormatJSON, DocumentFormatTemplateV1}
	indexModes := []struct {
		name    string
		indexes []IndexDefinition
	}{
		{name: "no_index"},
		{
			name: "2_indexes",
			indexes: []IndexDefinition{
				{Name: "group_1", Field: "group", ValueType: IndexValueBSONOrderedV2},
				{Name: "score_1", Field: "score", ValueType: IndexValueBSONOrderedV2},
			},
		},
	}

	for _, im := range indexModes {
		for _, format := range formats {
			t.Run(im.name+"/"+string(format), func(t *testing.T) {
				dir := t.TempDir()
				openOpts := backenddb.Options{
					Dir:        dir,
					CommandWAL: true,
					Durability: backenddb.DurabilityWALOnRelaxed,
				}
				db, err := backenddb.Open(openOpts)
				if err != nil {
					t.Fatalf("open db: %v", err)
				}
				mgr := NewCollectionManager(db)
				defer func() {
					_ = mgr.Close()
					_ = db.Close()
				}()

				colName := fmt.Sprintf("relaxed_del_%s_%s", im.name, format)
				if _, err := mgr.CreateCollection(&CollectionMeta{
					Name: colName,
					Options: CollectionOptions{
						DocumentFormat:        format,
						BufferedIndexedWrites: true,
					},
					Indexes: im.indexes,
				}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection(colName)
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}

				const totalDocs = 30
				ids := make([][]byte, totalDocs)
				docs := make([][]byte, totalDocs)
				for i := 0; i < totalDocs; i++ {
					id := fmt.Sprintf("d-%03d", i)
					raw := fmt.Sprintf(`{"_id":%q,"priority":%d,"group":"g%d","score":%d}`, id, totalDocs-i, i%3, i*10)
					ids[i] = []byte(id)
					docs[i] = encodeTestDocForFormat(t, format, raw)
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}

				cs, err := mgr.Watch(ctx, WatchOptions{Collection: colName, BufferSize: 64})
				if err != nil {
					t.Fatalf("Watch: %v", err)
				}
				defer func() { _ = cs.Close() }()

				// 1. Pop top 10 lowest priority docs via FindAndModify(Remove: true, Sort: priority ASC).
				// Priority is totalDocs-i, so lowest priorities are d-029 (1), d-028 (2), ..., d-020 (10).
				deletedSet := make(map[string]struct{})
				req := FindAndModifyRequest{
					Sort:   &FindAndModifySort{Field: "priority", Descending: false},
					Remove: true,
				}
				var idScratch []byte
				for step := 0; step < 10; step++ {
					res, err := col.FindAndModify(ctx, req)
					if err != nil || !res.Found {
						t.Fatalf("FindAndModify step %d = (%+v, %v)", step, res, err)
					}
					wantID := fmt.Sprintf("d-%03d", totalDocs-1-step)
					docFormat := format
					if format == DocumentFormatTemplateV1 && len(res.Document) > 0 && res.Document[0] == '{' {
						docFormat = DocumentFormatJSON
					}
					gotIDVal, exists := extractStoredSortFieldSegs(docFormat, res.Document, []string{"_id"}, nil, &idScratch)
					if !exists || gotIDVal.Kind != FieldValueString || gotIDVal.Str != wantID {
						t.Fatalf("FindAndModify step %d returned _id=(exists=%v, %+v), want %q", step, exists, gotIDVal, wantID)
					}
					deletedSet[wantID] = struct{}{}
				}
				if !col.hasBufferedIndexedDeletesOnly() {
					t.Fatalf("expected buffered deletes to remain buffered under command_wal_relaxed")
				}

				// 2. DeleteDocumentIf false predicate leaves doc intact; true predicate removes it.
				if deleted, err := col.DeleteDocumentIf([]byte("d-005"), func([]byte) (bool, error) { return false, nil }); err != nil || deleted {
					t.Fatalf("DeleteDocumentIf(false) = (%v, %v), want (false, nil)", deleted, err)
				}
				if deleted, err := col.DeleteDocumentIf([]byte("d-005"), func([]byte) (bool, error) { return true, nil }); err != nil || !deleted {
					t.Fatalf("DeleteDocumentIf(true) = (%v, %v), want (true, nil)", deleted, err)
				}
				deletedSet["d-005"] = struct{}{}

				// 3. DeleteBatch with mix of live, already-buffered-deleted, and missing IDs.
				nDel, err := col.DeleteBatch([][]byte{[]byte("d-000"), []byte("d-001"), []byte("d-005"), []byte("d-029"), []byte("missing")})
				if err != nil || nDel != 2 {
					t.Fatalf("DeleteBatch = (%d, %v), want (2, nil)", nDel, err)
				}
				deletedSet["d-000"] = struct{}{}
				deletedSet["d-001"] = struct{}{}

				if !col.hasBufferedIndexedDeletesOnly() {
					t.Fatalf("expected buffered deletes to still be buffered after DeleteDocumentIf+DeleteBatch")
				}

				// Verify change stream received exactly 13 delete events.
				emittedDeletes := make(map[string]int)
				for {
					ev, ok, err := cs.TryNext()
					if err != nil {
						t.Fatalf("cs.TryNext: %v", err)
					}
					if !ok {
						break
					}
					if ev.OperationType != ChangeOpDelete {
						t.Fatalf("unexpected change stream op %v for id %q", ev.OperationType, string(ev.DocumentID))
					}
					emittedDeletes[string(ev.DocumentID)]++
				}
				if len(emittedDeletes) != len(deletedSet) {
					t.Fatalf("expected %d delete change events, got %d (%v)", len(deletedSet), len(emittedDeletes), emittedDeletes)
				}
				for id := range deletedSet {
					if emittedDeletes[id] != 1 {
						t.Fatalf("delete event count for %q = %d, want 1", id, emittedDeletes[id])
					}
				}

				// Verify liveDocCount / EstimatedCount matches remaining docs.
				wantLive := int64(totalDocs - len(deletedSet))
				if est, err := col.EstimatedDocumentCount(); err != nil || est != wantLive {
					t.Fatalf("live EstimatedDocumentCount = (%d, %v), want %d", est, err, wantLive)
				}

				// 4. Uncheckpointed crash-reopen recovery WITHOUT Flush/Checkpoint/Close!
				crashDir := t.TempDir()
				copyDirForCrashSim(t, dir, crashDir)

				crashDB, err := backenddb.Open(backenddb.Options{
					Dir:        crashDir,
					CommandWAL: true,
					Durability: backenddb.DurabilityWALOnRelaxed,
				})
				if err != nil {
					t.Fatalf("reopen crash dir: %v", err)
				}
				crashMgr := NewCollectionManager(crashDB)
				defer func() {
					_ = crashMgr.Close()
					_ = crashDB.Close()
				}()
				crashCol, err := crashMgr.OpenCollection(colName)
				if err != nil {
					t.Fatalf("OpenCollection after crash: %v", err)
				}

				gotLive := 0
				for i := 0; i < totalDocs; i++ {
					id := fmt.Sprintf("d-%03d", i)
					_, found, err := crashCol.GetInto([]byte(id), nil)
					if err != nil {
						t.Fatalf("crashCol.GetInto(%s): %v", id, err)
					}
					_, wantDeleted := deletedSet[id]
					if wantDeleted && found {
						t.Fatalf("crash recovery resurrected deleted doc %s", id)
					}
					if !wantDeleted && !found {
						t.Fatalf("crash recovery lost live doc %s", id)
					}
					if found {
						gotLive++
					}
				}
				if int64(gotLive) != wantLive {
					t.Fatalf("crash recovery live count=%d, want %d", gotLive, wantLive)
				}
				if len(im.indexes) > 0 {
					// Verify secondary index agrees exactly with surviving primary docs after crash recovery.
					idxIDs, err := crashCol.FindByIndexValue("group_1", "g0")
					if err != nil {
						t.Fatalf("FindByIndexValue(group_1=g0): %v", err)
					}
					wantGroup0 := make(map[string]struct{})
					for i := 0; i < totalDocs; i += 3 {
						id := fmt.Sprintf("d-%03d", i)
						if _, del := deletedSet[id]; !del {
							wantGroup0[id] = struct{}{}
						}
					}
					gotGroup0 := make(map[string]struct{}, len(idxIDs))
					for _, id := range idxIDs {
						gotGroup0[string(id)] = struct{}{}
					}
					if len(gotGroup0) != len(wantGroup0) {
						t.Fatalf("FindByIndex(group_1=g0) returned %d ids (%v), want %d (%v)", len(gotGroup0), gotGroup0, len(wantGroup0), wantGroup0)
					}
					for id := range wantGroup0 {
						if _, ok := gotGroup0[id]; !ok {
							t.Fatalf("FindByIndex(group_1=g0) missing expected surviving id %q", id)
						}
					}
				}
			})
		}
	}
}

func TestRelaxedTemplateV1TD1IBufferedInsertAndUpdateCrashRecovery(t *testing.T) {
	ctx := context.Background()
	indexModes := []struct {
		name    string
		indexes []IndexDefinition
	}{
		{name: "no_index"},
		{
			name: "2_indexes",
			indexes: []IndexDefinition{
				{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
				{Name: "region_1", Field: "region", ValueType: IndexValueBSONOrderedV2},
			},
		},
	}

	for _, im := range indexModes {
		t.Run(im.name, func(t *testing.T) {
			dir := t.TempDir()
			db, err := backenddb.Open(backenddb.Options{
				Dir:        dir,
				CommandWAL: true,
				Durability: backenddb.DurabilityWALOnRelaxed,
			})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			mgr := NewCollectionManager(db)
			defer func() {
				_ = mgr.Close()
				_ = db.Close()
			}()

			colName := "tv1_relaxed_" + im.name
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: colName,
				Options: CollectionOptions{
					DocumentFormat:        DocumentFormatTemplateV1,
					BufferedIndexedWrites: true,
				},
				Indexes: im.indexes,
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(colName)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Batch 1: TD1I introducing schema A.
			b1IDs := [][]byte{[]byte("a1"), []byte("a2")}
			b1Docs := [][]byte{
				mustEncodeTemplateV1JSON(t, `{"_id":"a1","age":25,"region":"us-east","tag":1}`),
				mustEncodeTemplateV1JSON(t, `{"_id":"a2","age":30,"region":"us-west","tag":2}`),
			}
			if _, err := col.InsertBatch(b1IDs, b1Docs); err != nil {
				t.Fatalf("InsertBatch b1: %v", err)
			}

			// Batch 2: TD1I reusing schema A (must stay buffered & emit compact TD1D to WAL).
			b2IDs := [][]byte{[]byte("a3"), []byte("a4")}
			b2Docs := [][]byte{
				mustEncodeTemplateV1JSON(t, `{"_id":"a3","age":25,"region":"eu-west","tag":3}`),
				mustEncodeTemplateV1JSON(t, `{"_id":"a4","age":40,"region":"us-east","tag":4}`),
			}
			if _, err := col.InsertBatch(b2IDs, b2Docs); err != nil {
				t.Fatalf("InsertBatch b2: %v", err)
			}

			// Batch 3: TD1I introducing schema B while schema A is still buffered.
			b3IDs := [][]byte{[]byte("b1")}
			b3Docs := [][]byte{
				mustEncodeTemplateV1JSON(t, `{"_id":"b1","age":25,"region":"ap-south","tag":5,"extra":"hello"}`),
			}
			if _, err := col.InsertBatch(b3IDs, b3Docs); err != nil {
				t.Fatalf("InsertBatch b3: %v", err)
			}

			// Batch 4: MutateByFilter updating tag on age==25 (a1, a3, b1).
			mutRes, err := col.MutateByFilter(ctx,
				DocumentFilter{Predicates: []FieldPredicate{{Field: "age", Op: FilterOpEq, Value: FieldInt64(25)}}},
				DocumentMutation{Ops: []FieldMutation{{Op: FieldOpSet, Path: "tag", Value: FieldInt64(99)}}},
				MutateByFilterOptions{Multi: true},
			)
			if err != nil || mutRes.MatchedCount != 3 || mutRes.ModifiedCount != 3 {
				t.Fatalf("MutateByFilter = (%+v, %v), want matched=3 modified=3", mutRes, err)
			}

			// Uncheckpointed crash-reopen recovery WITHOUT Flush/Checkpoint/Close!
			crashDir := t.TempDir()
			copyDirForCrashSim(t, dir, crashDir)

			crashDB, err := backenddb.Open(backenddb.Options{
				Dir:        crashDir,
				CommandWAL: true,
				Durability: backenddb.DurabilityWALOnRelaxed,
			})
			if err != nil {
				t.Fatalf("reopen crash dir: %v", err)
			}
			crashMgr := NewCollectionManager(crashDB)
			defer func() {
				_ = crashMgr.Close()
				_ = crashDB.Close()
			}()
			crashCol, err := crashMgr.OpenCollection(colName)
			if err != nil {
				t.Fatalf("OpenCollection after crash: %v", err)
			}

			mat, err := crashCol.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			defer func() { _ = mat.Close() }()

			wantTag := map[string]int64{"a1": 99, "a2": 2, "a3": 99, "a4": 4, "b1": 99}
			for id, expectedTag := range wantTag {
				raw, found, err := crashCol.GetInto([]byte(id), nil)
				if err != nil || !found {
					t.Fatalf("crashCol.GetInto(%s) = (found=%v, err=%v)", id, found, err)
				}
				jsonBytes, err := mat.MaterializeJSONInto(nil, raw)
				if err != nil {
					t.Fatalf("MaterializeJSONInto(%s): %v", id, err)
				}
				wantSub := fmt.Sprintf(`"tag":%d`, expectedTag)
				if !bytesContains(jsonBytes, []byte(wantSub)) {
					t.Fatalf("doc %s materialized=%s, want substring %s", id, string(jsonBytes), wantSub)
				}
				if id == "b1" && !bytesContains(jsonBytes, []byte(`"extra":"hello"`)) {
					t.Fatalf("doc b1 materialized=%s, missing extra field", string(jsonBytes))
				}
			}
		})
	}
}

func bytesContains(haystack, needle []byte) bool {
	if len(needle) == 0 {
		return true
	}
	for i := 0; i+len(needle) <= len(haystack); i++ {
		match := true
		for j := range needle {
			if haystack[i+j] != needle[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func TestRelaxedTemplateV1ConcurrentNewTemplatesLinearizable(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: true,
		Durability: backenddb.DurabilityWALOnRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(db)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	const colName = "tv1_concurrent_templates"
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: colName,
		Options: CollectionOptions{
			DocumentFormat:        DocumentFormatTemplateV1,
			BufferedIndexedWrites: true,
		},
		Indexes: []IndexDefinition{
			{Name: "worker_1", Field: "worker", ValueType: IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const workers = 4
	const batchesPerWorker = 6
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		workerID := w
		go func() {
			for b := 0; b < batchesPerWorker; b++ {
				id := fmt.Sprintf("w%d-b%d", workerID, b)
				// Distinct field name per (worker, batch) forces new TD1T template creation concurrently.
				raw := fmt.Sprintf(`{"_id":%q,"worker":%d,"f_%d_%d":"val-%d-%d"}`, id, workerID, workerID, b, workerID, b)
				enc, encErr := EncodeTemplateV1DocumentJSON([]byte(raw))
				if encErr != nil {
					errCh <- encErr
					return
				}
				if _, insErr := col.InsertBatch([][]byte{[]byte(id)}, [][]byte{enc}); insErr != nil {
					errCh <- insErr
					return
				}
			}
			errCh <- nil
		}()
	}
	for w := 0; w < workers; w++ {
		if wErr := <-errCh; wErr != nil {
			t.Fatalf("worker failed: %v", wErr)
		}
	}

	// Verify uncheckpointed crash-reopen preserves every distinct template and document!
	crashDir := t.TempDir()
	copyDirForCrashSim(t, dir, crashDir)

	crashDB, err := backenddb.Open(backenddb.Options{
		Dir:        crashDir,
		CommandWAL: true,
		Durability: backenddb.DurabilityWALOnRelaxed,
	})
	if err != nil {
		t.Fatalf("reopen crash dir: %v", err)
	}
	crashMgr := NewCollectionManager(crashDB)
	defer func() {
		_ = crashMgr.Close()
		_ = crashDB.Close()
	}()
	crashCol, err := crashMgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection after crash: %v", err)
	}
	mat, err := crashCol.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	for w := 0; w < workers; w++ {
		for b := 0; b < batchesPerWorker; b++ {
			id := fmt.Sprintf("w%d-b%d", w, b)
			raw, found, err := crashCol.GetInto([]byte(id), nil)
			if err != nil || !found {
				t.Fatalf("crashCol.GetInto(%s) = (found=%v, err=%v)", id, found, err)
			}
			jsonBytes, err := mat.MaterializeJSONInto(nil, raw)
			if err != nil {
				t.Fatalf("MaterializeJSONInto(%s): %v", id, err)
			}
			wantField := fmt.Sprintf(`"f_%d_%d":"val-%d-%d"`, w, b, w, b)
			if !bytesContains(jsonBytes, []byte(wantField)) {
				t.Fatalf("doc %s materialized=%s, want %s", id, string(jsonBytes), wantField)
			}
		}
	}
}

func TestRelaxedBufferedDeleteAutoFlushBoundedUnindexed(t *testing.T) {
	defaultOpts := bufferedDeleteFlushOptions(CollectionMeta{Name: "unindexed_default"})
	if defaultOpts.BufferedIndexedWriteMaxDocuments != DefaultIndexedWriteMemtableMaxDocuments {
		t.Fatalf("default max docs=%d, want %d", defaultOpts.BufferedIndexedWriteMaxDocuments, DefaultIndexedWriteMemtableMaxDocuments)
	}
	if defaultOpts.BufferedIndexedWriteMaxBytes != defaultBufferedDeleteMaxBytes {
		t.Fatalf("default max bytes=%d, want %d", defaultOpts.BufferedIndexedWriteMaxBytes, defaultBufferedDeleteMaxBytes)
	}
	if defaultOpts.BufferedIndexedWriteMaxRootRuns != DefaultIndexedWriteMemtableMaxRootRuns {
		t.Fatalf("default max root runs=%d, want %d", defaultOpts.BufferedIndexedWriteMaxRootRuns, DefaultIndexedWriteMemtableMaxRootRuns)
	}

	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: true,
		Durability: backenddb.DurabilityWALOnRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(db)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	const colName = "unindexed_bounded_del"
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: colName,
		Options: CollectionOptions{
			DocumentFormat:                   DocumentFormatJSON,
			BufferedIndexedWriteMaxDocuments: 4,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ids := make([][]byte, 8)
	docs := make([][]byte, 8)
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("k%d", i)
		ids[i] = []byte(id)
		docs[i] = []byte(fmt.Sprintf(`{"_id":%q,"v":%d}`, id, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// First 3 deletes stay buffered (< threshold 4).
	for i := 0; i < 3; i++ {
		if deleted, err := col.DeleteDocument(ids[i]); err != nil || !deleted {
			t.Fatalf("DeleteDocument(%s) = (%v, %v)", string(ids[i]), deleted, err)
		}
	}
	if !col.hasBufferedIndexedDeletesOnly() {
		t.Fatal("expected first 3 unindexed deletes to remain buffered below threshold")
	}

	// 4th delete hits threshold 4 and auto-flushes.
	if deleted, err := col.DeleteDocument(ids[3]); err != nil || !deleted {
		t.Fatalf("DeleteDocument(k3) = (%v, %v)", deleted, err)
	}
	if col.hasBufferedIndexedDeletesOnly() {
		t.Fatal("expected 4th unindexed delete to trigger automatic threshold flush")
	}
	for i := 0; i < 8; i++ {
		_, found, err := col.GetInto(ids[i], nil)
		if err != nil {
			t.Fatalf("GetInto(%s): %v", string(ids[i]), err)
		}
		wantFound := i >= 4
		if found != wantFound {
			t.Fatalf("GetInto(%s) found=%v, want %v", string(ids[i]), found, wantFound)
		}
	}
}

func TestRelaxedWALOffBufferedDeleteThresholdFlushRollback(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: false,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(db)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	const colName = "wal_off_del_rollback"
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: colName,
		Options: CollectionOptions{
			DocumentFormat:                   DocumentFormatJSON,
			BufferedIndexedWriteMaxDocuments: 2,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2"), []byte("d3")},
		[][]byte{[]byte(`{"_id":"d1"}`), []byte(`{"_id":"d2"}`), []byte(`{"_id":"d3"}`)},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Delete d1: stays buffered (count=1 < threshold 2).
	if n, err := col.DeleteBatch([][]byte{[]byte("d1")}); err != nil || n != 1 {
		t.Fatalf("DeleteBatch(d1) = (%d, %v), want (1, nil)", n, err)
	}
	if !col.hasBufferedIndexedDeletesOnly() {
		t.Fatal("expected d1 delete to stay buffered")
	}

	// Inject a pre-publication flush failure when d2 triggers the threshold flush (count=2).
	col.writeDomain.mu.Lock()
	col.writeDomain.indexedPublishingUnits = []indexedFlushUnit{{}}
	col.writeDomain.mu.Unlock()

	n, err := col.DeleteBatch([][]byte{[]byte("d2")})
	if err == nil || n != 0 {
		t.Fatalf("DeleteBatch(d2) with injected flush error = (%d, %v), want (0, error)", n, err)
	}

	// Clear injected failure and verify d2 was rolled back (still live!) while d1 remains deleted.
	col.writeDomain.mu.Lock()
	col.writeDomain.indexedPublishingUnits = nil
	col.writeDomain.mu.Unlock()

	if _, found, err := col.GetInto([]byte("d2"), nil); err != nil || !found {
		t.Fatalf("d2 after failed WAL-off threshold flush: found=%v err=%v, want (true, nil)", found, err)
	}
	if _, found, err := col.GetInto([]byte("d1"), nil); err != nil || found {
		t.Fatalf("d1 after rolled-back d2 flush: found=%v err=%v, want (false, nil)", found, err)
	}

	// Retrying DeleteBatch(d2) now succeeds and flushes both d1 and d2 cleanly.
	if n, err := col.DeleteBatch([][]byte{[]byte("d2")}); err != nil || n != 1 {
		t.Fatalf("DeleteBatch(d2) retry = (%d, %v), want (1, nil)", n, err)
	}
	if _, found, err := col.GetInto([]byte("d2"), nil); err != nil || found {
		t.Fatalf("d2 after retry delete: found=%v err=%v, want (false, nil)", found, err)
	}
	if _, found, err := col.GetInto([]byte("d3"), nil); err != nil || !found {
		t.Fatalf("d3 should remain live: found=%v err=%v, want (true, nil)", found, err)
	}
}

func TestRelaxedWALOffDeleteThenSingleInsertFlushAndReinsert(t *testing.T) {
	formats := []DocumentFormat{DocumentFormatJSON, DocumentFormatBSON, DocumentFormatTemplateV1}
	for _, format := range formats {
		t.Run(string(format), func(t *testing.T) {
			dir := t.TempDir()
			db, err := backenddb.Open(backenddb.Options{
				Dir:        dir,
				CommandWAL: false,
				Durability: backenddb.DurabilityWALOffRelaxed,
			})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			mgr := NewCollectionManager(db)
			defer func() {
				_ = mgr.Close()
				_ = db.Close()
			}()

			colName := "wal_off_del_ins_" + string(format)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name:    colName,
				Options: CollectionOptions{DocumentFormat: format},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(colName)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			docA1 := encodeTestDocForFormat(t, format, `{"_id":"a","v":1}`)
			docA2 := encodeTestDocForFormat(t, format, `{"_id":"a","v":2}`)
			docB := encodeTestDocForFormat(t, format, `{"_id":"b","v":10}`)

			// 1. Insert(a) -> Flush -> DeleteDocument(a) -> Insert(b) -> Flush -> GetInto(b)
			if _, err := col.Insert([]byte("a"), docA1); err != nil {
				t.Fatalf("Insert(a): %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush after Insert(a): %v", err)
			}
			if deleted, err := col.DeleteDocument([]byte("a")); err != nil || !deleted {
				t.Fatalf("DeleteDocument(a) = (%v, %v), want (true, nil)", deleted, err)
			}
			if !col.hasBufferedIndexedDeletesOnly() {
				t.Fatal("expected DeleteDocument(a) to stay buffered")
			}
			if _, err := col.Insert([]byte("b"), docB); err != nil {
				t.Fatalf("Insert(b) after buffered delete: %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush after Insert(b): %v", err)
			}
			if _, found, err := col.GetInto([]byte("a"), nil); err != nil || found {
				t.Fatalf("GetInto(a) = (found=%v, err=%v), want (false, nil)", found, err)
			}
			if _, found, err := col.GetInto([]byte("b"), nil); err != nil || !found {
				t.Fatalf("GetInto(b) = (found=%v, err=%v), want (true, nil)", found, err)
			}

			// 2. Delete(b) -> re-insert b before flush -> Flush -> GetInto(b)
			if deleted, err := col.DeleteDocument([]byte("b")); err != nil || !deleted {
				t.Fatalf("DeleteDocument(b) = (%v, %v), want (true, nil)", deleted, err)
			}
			if !col.hasBufferedIndexedDeletesOnly() {
				t.Fatal("expected DeleteDocument(b) to stay buffered")
			}
			if _, err := col.Insert([]byte("b"), docB); err != nil {
				t.Fatalf("re-Insert(b) before flush: %v", err)
			}
			if _, err := col.Insert([]byte("a"), docA2); err != nil {
				t.Fatalf("re-Insert(a): %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush after re-inserts: %v", err)
			}
			if _, found, err := col.GetInto([]byte("b"), nil); err != nil || !found {
				t.Fatalf("GetInto(b) after re-insert = (found=%v, err=%v), want (true, nil)", found, err)
			}
			if _, found, err := col.GetInto([]byte("a"), nil); err != nil || !found {
				t.Fatalf("GetInto(a) after re-insert = (found=%v, err=%v), want (true, nil)", found, err)
			}
		})
	}
}
