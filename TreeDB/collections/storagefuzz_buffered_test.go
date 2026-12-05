package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
)

type storagefuzzDoc struct {
	ID       string `json:"_id"`
	Group    string `json:"group"`
	Score    int64  `json:"score"`
	Priority int64  `json:"priority"`
	Tag      int64  `json:"tag"`
	Extra    string `json:"extra,omitempty"`
}

func (d storagefuzzDoc) canonicalJSON() []byte {
	b, err := json.Marshal(d)
	if err != nil {
		panic(fmt.Sprintf("marshal storagefuzzDoc: %v", err))
	}
	return b
}

func mustParseStoragefuzzDoc(tb testing.TB, raw []byte) storagefuzzDoc {
	tb.Helper()
	var doc storagefuzzDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		tb.Fatalf("unmarshal materialized doc %q: %v", string(raw), err)
	}
	return doc
}

func (c *Collection) storagefuzzBufferedWriteWitness() (count int, deletesOnly bool, hasPending bool) {
	if c == nil || c.writeDomain == nil {
		return 0, false, false
	}
	domain := c.writeDomain
	domain.mu.RLock()
	defer domain.mu.RUnlock()
	pending := domain.count > 0 ||
		hasBufferedNoIndexTableWritesLocked(domain) ||
		hasBufferedIndexedPendingWrites(domain)
	return domain.count, domain.indexedDeletesOnly, pending
}

func assertStoragefuzzBufferedTD1IActive(tb testing.TB, col *Collection, label string) {
	tb.Helper()
	count, deletesOnly, hasPending := col.storagefuzzBufferedWriteWitness()
	if count <= 0 || deletesOnly || !hasPending {
		tb.Fatalf("%s: expected active #6336 buffered TD1I write domain, got count=%d deletesOnly=%v hasPending=%v",
			label, count, deletesOnly, hasPending)
	}
}

func assertStoragefuzzBufferedDeletesActive(tb testing.TB, col *Collection, label string) {
	tb.Helper()
	if !col.hasBufferedIndexedDeletesOnly() {
		count, deletesOnly, hasPending := col.storagefuzzBufferedWriteWitness()
		tb.Fatalf("%s: expected active #6336 buffered delete domain, got count=%d deletesOnly=%v hasPending=%v",
			label, count, deletesOnly, hasPending)
	}
}

func assertStoragefuzzWriteDomainFlushed(tb testing.TB, col *Collection, label string) {
	tb.Helper()
	count, deletesOnly, hasPending := col.storagefuzzBufferedWriteWitness()
	if count != 0 || deletesOnly || hasPending {
		tb.Fatalf("%s: expected flushed write domain, got count=%d deletesOnly=%v hasPending=%v",
			label, count, deletesOnly, hasPending)
	}
}

func verifyStoragefuzzCollectionParity(
	tb testing.TB,
	col *Collection,
	model *storagefuzz.Model,
	keySpace []string,
	groups []string,
	scores []int64,
	hasIndexes bool,
	label string,
) {
	tb.Helper()

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		tb.Fatalf("%s: NewStoredDocumentJSONMaterializer: %v", label, err)
	}
	defer func() { _ = mat.Close() }()

	gotMap := make(map[string][]byte, model.Len())
	wantByGroup := make(map[string]map[string]struct{}, len(groups))
	wantByScore := make(map[int64]map[string]struct{}, len(scores))
	for _, g := range groups {
		wantByGroup[g] = make(map[string]struct{})
	}
	for _, s := range scores {
		wantByScore[s] = make(map[string]struct{})
	}

	for _, id := range keySpace {
		raw, found, err := col.GetInto([]byte(id), nil)
		if err != nil {
			tb.Fatalf("%s: GetInto(%s): %v", label, id, err)
		}
		if !found {
			continue
		}
		jsonBytes, err := mat.MaterializeJSONInto(nil, raw)
		if err != nil {
			tb.Fatalf("%s: MaterializeJSONInto(%s): %v", label, id, err)
		}
		doc := mustParseStoragefuzzDoc(tb, jsonBytes)
		if doc.ID != id {
			tb.Fatalf("%s: materialized doc _id=%q, want %q", label, doc.ID, id)
		}
		gotMap[id] = doc.canonicalJSON()
		if _, ok := wantByGroup[doc.Group]; !ok {
			wantByGroup[doc.Group] = make(map[string]struct{})
		}
		wantByGroup[doc.Group][id] = struct{}{}
		if _, ok := wantByScore[doc.Score]; !ok {
			wantByScore[doc.Score] = make(map[string]struct{})
		}
		wantByScore[doc.Score][id] = struct{}{}
	}

	if err := model.EqualMap(gotMap); err != nil {
		tb.Fatalf("%s: primary state mismatch vs storagefuzz.Model: %v", label, err)
	}

	if est, err := col.EstimatedDocumentCount(); err != nil {
		tb.Fatalf("%s: EstimatedDocumentCount: %v", label, err)
	} else if est != int64(model.Len()) {
		tb.Fatalf("%s: EstimatedDocumentCount=%d, want %d", label, est, model.Len())
	}

	if !hasIndexes {
		return
	}

	for _, g := range groups {
		idxIDs, err := col.FindByIndexValue("group_1", g)
		if err != nil {
			tb.Fatalf("%s: FindByIndexValue(group_1=%q): %v", label, g, err)
		}
		assertIndexSetEquals(tb, label+":group_1="+g, idxIDs, wantByGroup[g])
	}
	for _, s := range scores {
		idxIDs, err := col.FindByIndexValue("score_1", s)
		if err != nil {
			tb.Fatalf("%s: FindByIndexValue(score_1=%d): %v", label, s, err)
		}
		assertIndexSetEquals(tb, fmt.Sprintf("%s:score_1=%d", label, s), idxIDs, wantByScore[s])
	}
}

func assertIndexSetEquals(tb testing.TB, label string, got [][]byte, want map[string]struct{}) {
	tb.Helper()
	gotSet := make(map[string]struct{}, len(got))
	for _, id := range got {
		s := string(id)
		if _, dup := gotSet[s]; dup {
			tb.Fatalf("%s: duplicate secondary index id %q", label, s)
		}
		gotSet[s] = struct{}{}
	}
	if len(gotSet) != len(want) {
		tb.Fatalf("%s: secondary index count=%d (%v), want %d (%v)", label, len(gotSet), storagefuzzSortedKeys(gotSet), len(want), storagefuzzSortedKeys(want))
	}
	for id := range want {
		if _, ok := gotSet[id]; !ok {
			tb.Fatalf("%s: secondary index missing expected live id %q (got=%v)", label, id, storagefuzzSortedKeys(gotSet))
		}
	}
}

func storagefuzzSortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// resyncAmbiguousMutation is used ONLY when a live mutation returns
// ErrCommitAmbiguous, where that single in-flight write may or may not have
// been accepted. Unlike crash recovery, a live DB must NOT drop earlier
// acknowledged writes: the live state must match either the immediately prior
// acknowledged state (not applied) or that state with applyInFlight applied
// atomically (applied). Both model and oracle remain strictly synchronized.
func resyncAmbiguousMutation(
	tb testing.TB,
	col *Collection,
	keySpace []string,
	opLabel string,
	model *storagefuzz.Model,
	oracle *storagefuzz.HistoryOracle,
	applyInFlight func(*storagefuzz.Model),
) *storagefuzz.Model {
	tb.Helper()
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		tb.Fatalf("%s resync NewStoredDocumentJSONMaterializer: %v", opLabel, err)
	}
	defer func() { _ = mat.Close() }()

	got := make(map[string][]byte, len(keySpace))
	for _, id := range keySpace {
		raw, found, err := col.GetInto([]byte(id), nil)
		if err != nil {
			tb.Fatalf("%s resync GetInto(%s): %v", opLabel, id, err)
		}
		if !found {
			continue
		}
		jsonBytes, err := mat.MaterializeJSONInto(nil, raw)
		if err != nil {
			tb.Fatalf("%s resync MaterializeJSONInto(%s): %v", opLabel, id, err)
		}
		got[id] = mustParseStoragefuzzDoc(tb, jsonBytes).canonicalJSON()
	}

	// Live state must equal either prior acknowledged state (not applied) or
	// prior acknowledged state + applyInFlight applied atomically (applied).
	if errNotApplied := model.EqualMap(got); errNotApplied == nil {
		if err := oracle.Current().EqualMap(got); err != nil {
			tb.Fatalf("%s ambiguous resync: oracle out of sync with prior model: %v", opLabel, err)
		}
		return model
	} else {
		applied := model.Clone()
		applyInFlight(applied)
		if errApplied := applied.EqualMap(got); errApplied == nil {
			oracle.RecordWrite(opLabel+"_ambiguous_applied", false, applyInFlight)
			if err := oracle.Current().EqualMap(got); err != nil {
				tb.Fatalf("%s ambiguous resync: oracle out of sync with applied model: %v", opLabel, err)
			}
			return applied
		} else {
			tb.Fatalf("%s ambiguous commit left illegal live state (neither prior acknowledged state [%v] nor atomically applied state [%v])",
				opLabel, errNotApplied, errApplied)
			return model
		}
	}
}

func runStoragefuzzBufferedRelaxedFixture(t *testing.T, seed int64, steps int, hasIndexes bool) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()

	openRelaxed := func() (*backenddb.DB, *CollectionManager, *Collection) {
		db, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			CommandWAL: true,
			Durability: backenddb.DurabilityWALOnRelaxed,
		})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		mgr := NewCollectionManager(db)
		return db, mgr, nil
	}

	db, mgr, _ := openRelaxed()
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = db.Close()
		}
	}()

	const colName = "sf_buffered_relaxed"
	var indexes []IndexDefinition
	if hasIndexes {
		indexes = []IndexDefinition{
			{Name: "group_1", Field: "group", ValueType: IndexValueBSONOrderedV2},
			{Name: "score_1", Field: "score", ValueType: IndexValueBSONOrderedV2},
		}
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: colName,
		Options: CollectionOptions{
			DocumentFormat:                   DocumentFormatTemplateV1,
			BufferedIndexedWrites:            true,
			DisableBufferedIndexedAsyncFlush: true,
		},
		Indexes: indexes,
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const numKeys = 24
	keySpace := make([]string, numKeys)
	for i := 0; i < numKeys; i++ {
		keySpace[i] = fmt.Sprintf("k-%03d", i)
	}
	groups := []string{"g0", "g1", "g2", "g3"}
	scores := []int64{10, 20, 30, 40, 50}

	oracle := storagefuzz.NewHistoryOracle()
	model := storagefuzz.NewModel()

	// 1. Positive path witness: TD1I InsertBatch MUST enter the #6336 buffered write domain.
	seedIDs := make([][]byte, 6)
	seedDocs := make([][]byte, 6)
	seedStructs := make([]storagefuzzDoc, 6)
	for i := 0; i < 6; i++ {
		d := storagefuzzDoc{
			ID:       keySpace[i],
			Group:    groups[i%len(groups)],
			Score:    scores[i%len(scores)],
			Priority: int64(100 - i),
			Tag:      int64(i + 1),
		}
		seedStructs[i] = d
		seedIDs[i] = []byte(d.ID)
		seedDocs[i] = mustEncodeTemplateV1JSON(t, string(d.canonicalJSON()))
	}
	if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
		t.Fatalf("seed InsertBatch: %v", err)
	}
	assertStoragefuzzBufferedTD1IActive(t, col, "seed TD1I InsertBatch")
	oracle.RecordWrite("seed_insert_batch", false, func(m *storagefuzz.Model) {
		for _, d := range seedStructs {
			m.Set([]byte(d.ID), d.canonicalJSON())
		}
	})
	for _, d := range seedStructs {
		model.Set([]byte(d.ID), d.canonicalJSON())
	}
	verifyStoragefuzzCollectionParity(t, col, model, keySpace, groups, scores, hasIndexes, "after_seed_buffered")

	// Flush clears buffered TD1I state.
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush after seed: %v", err)
	}
	assertStoragefuzzWriteDomainFlushed(t, col, "after seed Flush")
	oracle.RecordBarrier("flush_after_seed")

	// 2. Positive path witness: buffered deletes (FindAndModify Remove + DeleteDocument)
	// MUST enter the #6336 buffered delete domain before Flush.
	famRes, err := col.FindAndModify(ctx, FindAndModifyRequest{
		Sort:   &FindAndModifySort{Field: "priority", Descending: false},
		Remove: true,
	})
	if err != nil || !famRes.Found {
		t.Fatalf("witness FindAndModify(Remove: true) = (%+v, %v), want Found=true", famRes, err)
	}
	assertStoragefuzzBufferedDeletesActive(t, col, "witness FindAndModify(Remove)")
	// Lowest priority among seed docs 0..5 (priorities 100..95) is k-005 (priority 95).
	model.Delete([]byte("k-005"))
	oracle.RecordDelete([]byte("k-005"), false)

	if deleted, err := col.DeleteDocument([]byte("k-004")); err != nil || !deleted {
		t.Fatalf("witness DeleteDocument(k-004) = (%v, %v), want (true, nil)", deleted, err)
	}
	assertStoragefuzzBufferedDeletesActive(t, col, "witness DeleteDocument")
	model.Delete([]byte("k-004"))
	oracle.RecordDelete([]byte("k-004"), false)

	verifyStoragefuzzCollectionParity(t, col, model, keySpace, groups, scores, hasIndexes, "after_buffered_deletes")

	// Reinsert k-004 while delete was buffered, then FlushAll.
	reinsDoc := storagefuzzDoc{
		ID:       "k-004",
		Group:    "g2",
		Score:    50,
		Priority: 77,
		Tag:      42,
		Extra:    "reinserted",
	}
	if _, err := col.InsertBatch([][]byte{[]byte(reinsDoc.ID)}, [][]byte{mustEncodeTemplateV1JSON(t, string(reinsDoc.canonicalJSON()))}); err != nil {
		t.Fatalf("reinsert k-004: %v", err)
	}
	model.Set([]byte(reinsDoc.ID), reinsDoc.canonicalJSON())
	oracle.RecordSet([]byte(reinsDoc.ID), reinsDoc.canonicalJSON(), false)

	if err := mgr.FlushAll(); err != nil {
		t.Fatalf("FlushAll after reinsert: %v", err)
	}
	assertStoragefuzzWriteDomainFlushed(t, col, "after witness FlushAll")
	oracle.RecordBarrier("witness_flush_all")
	verifyStoragefuzzCollectionParity(t, col, model, keySpace, groups, scores, hasIndexes, "after_witness_flush_all")

	// 3. Randomized stateful fuzz sequence: insert/update/delete/reinsert/FindAndModify/Flush/reopen.
	rng := rand.New(rand.NewSource(seed))
	nextTag := int64(100)
	nextPriority := int64(1000)

	handleMutationErr := func(opLabel string, err error, applyInFlight func(*storagefuzz.Model)) bool {
		if err == nil {
			return true
		}
		if errors.Is(err, ErrMutationNotAccepted) {
			// Only pre-acceptance refusal may assume absence.
			return false
		}
		if errors.Is(err, ErrCommitAmbiguous) {
			// Honest ambiguity handling: allow only the single in-flight op (applied
			// or not applied relative to the immediately prior acknowledged state)
			// and keep model and oracle strictly synchronized.
			model = resyncAmbiguousMutation(t, col, keySpace, opLabel, model, oracle, applyInFlight)
			return false
		}
		t.Fatalf("%s unexpected error: %v", opLabel, err)
		return false
	}

	for step := 0; step < steps; step++ {
		op := rng.Intn(100)
		switch {
		case op < 30:
			// TD1I InsertBatch for 1..3 absent keys (supports new template layouts via optional Extra).
			var batchIDs [][]byte
			var batchDocs [][]byte
			var batchStructs []storagefuzzDoc
			batchLen := 1 + rng.Intn(3)
			seen := make(map[string]struct{}, batchLen)
			for j := 0; j < batchLen; j++ {
				id := keySpace[rng.Intn(numKeys)]
				if _, dup := seen[id]; dup {
					continue
				}
				if _, exists := model.Get([]byte(id)); exists {
					continue
				}
				seen[id] = struct{}{}
				nextTag++
				nextPriority++
				extra := ""
				if rng.Intn(3) == 0 {
					extra = fmt.Sprintf("ext-%d", nextTag)
				}
				d := storagefuzzDoc{
					ID:       id,
					Group:    groups[rng.Intn(len(groups))],
					Score:    scores[rng.Intn(len(scores))],
					Priority: nextPriority,
					Tag:      nextTag,
					Extra:    extra,
				}
				batchIDs = append(batchIDs, []byte(id))
				batchDocs = append(batchDocs, mustEncodeTemplateV1JSON(t, string(d.canonicalJSON())))
				batchStructs = append(batchStructs, d)
			}
			if len(batchIDs) == 0 {
				continue
			}
			_, err := col.InsertBatch(batchIDs, batchDocs)
			applyFn := func(m *storagefuzz.Model) {
				for _, d := range batchStructs {
					m.Set([]byte(d.ID), d.canonicalJSON())
				}
			}
			if handleMutationErr(fmt.Sprintf("step%d_insert_batch", step), err, applyFn) {
				applyFn(model)
				oracle.RecordWrite("insert_batch", false, applyFn)
			}

		case op < 52:
			// MutateDocument on a random live key (updating indexed + non-indexed fields).
			id := keySpace[rng.Intn(numKeys)]
			rawCur, exists := model.Get([]byte(id))
			if !exists {
				continue
			}
			cur := mustParseStoragefuzzDoc(t, rawCur)
			nextTag++
			newGroup := groups[rng.Intn(len(groups))]
			newScore := scores[rng.Intn(len(scores))]
			res, err := col.MutateDocument([]byte(id), DocumentMutation{
				Ops: []FieldMutation{
					{Op: FieldOpSet, Path: "group", Value: FieldString(newGroup)},
					{Op: FieldOpSet, Path: "score", Value: FieldInt64(newScore)},
					{Op: FieldOpSet, Path: "tag", Value: FieldInt64(nextTag)},
				},
			}, MutateOptions{})
			cur.Group = newGroup
			cur.Score = newScore
			cur.Tag = nextTag
			updatedJSON := cur.canonicalJSON()
			applyFn := func(m *storagefuzz.Model) {
				m.Set([]byte(id), updatedJSON)
			}
			if handleMutationErr(fmt.Sprintf("step%d_mutate_doc", step), err, applyFn) {
				if res.MatchedCount != 1 {
					t.Fatalf("step %d MutateDocument(%s) matched=%d, want 1", step, id, res.MatchedCount)
				}
				applyFn(model)
				oracle.RecordWrite("mutate_doc", false, applyFn)
			}

		case op < 68:
			// DeleteBatch with mix of live and absent keys (unique IDs per batch).
			n := 1 + rng.Intn(3)
			delIDs := make([][]byte, 0, n)
			seenDel := make(map[string]struct{}, n)
			wantDeleted := make(map[string]struct{}, n)
			for j := 0; j < n; j++ {
				id := keySpace[rng.Intn(numKeys)]
				if _, dup := seenDel[id]; dup {
					continue
				}
				seenDel[id] = struct{}{}
				delIDs = append(delIDs, []byte(id))
				if _, exists := model.Get([]byte(id)); exists {
					wantDeleted[id] = struct{}{}
				}
			}
			gotDel, err := col.DeleteBatch(delIDs)
			applyFn := func(m *storagefuzz.Model) {
				for id := range wantDeleted {
					m.Delete([]byte(id))
				}
			}
			if handleMutationErr(fmt.Sprintf("step%d_delete_batch", step), err, applyFn) {
				if gotDel != len(wantDeleted) {
					t.Fatalf("step %d DeleteBatch = %d, want %d", step, gotDel, len(wantDeleted))
				}
				applyFn(model)
				oracle.RecordWrite("delete_batch", false, applyFn)
			}

		case op < 80:
			// FindAndModify(Remove: true, Sort: priority ASC) -> removes lowest-priority live doc.
			var minID string
			var minPriority int64
			hasMin := false
			for _, id := range keySpace {
				rawCur, exists := model.Get([]byte(id))
				if !exists {
					continue
				}
				doc := mustParseStoragefuzzDoc(t, rawCur)
				if !hasMin || doc.Priority < minPriority || (doc.Priority == minPriority && id < minID) {
					minID = id
					minPriority = doc.Priority
					hasMin = true
				}
			}
			res, err := col.FindAndModify(ctx, FindAndModifyRequest{
				Sort:   &FindAndModifySort{Field: "priority", Descending: false},
				Remove: true,
			})
			applyFn := func(m *storagefuzz.Model) {
				if hasMin {
					m.Delete([]byte(minID))
				}
			}
			if handleMutationErr(fmt.Sprintf("step%d_fam_remove", step), err, applyFn) {
				if res.Found != hasMin {
					t.Fatalf("step %d FindAndModify(Remove) found=%v, want %v", step, res.Found, hasMin)
				}
				if hasMin {
					applyFn(model)
					oracle.RecordWrite("fam_remove", false, applyFn)
				}
			}

		case op < 90:
			// Flush or FlushAll and verify write domain drained + parity.
			if step%2 == 0 {
				if err := col.Flush(); err != nil {
					t.Fatalf("step %d Flush: %v", step, err)
				}
			} else {
				if err := mgr.FlushAll(); err != nil {
					t.Fatalf("step %d FlushAll: %v", step, err)
				}
			}
			assertStoragefuzzWriteDomainFlushed(t, col, fmt.Sprintf("step%d_flush", step))
			oracle.RecordBarrier(fmt.Sprintf("step%d_flush", step))
			verifyStoragefuzzCollectionParity(t, col, model, keySpace, groups, scores, hasIndexes, fmt.Sprintf("step%d_post_flush", step))

		default:
			// Clean close + reopen recovery and verify exact parity vs model.
			if err := mgr.Close(); err != nil {
				t.Fatalf("step %d mgr.Close: %v", step, err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("step %d db.Close: %v", step, err)
			}
			closed = true
			oracle.RecordBarrier(fmt.Sprintf("step%d_clean_close", step))

			db, mgr, _ = openRelaxed()
			closed = false
			col, err = mgr.OpenCollection(colName)
			if err != nil {
				t.Fatalf("step %d OpenCollection after reopen: %v", step, err)
			}
			verifyStoragefuzzCollectionParity(t, col, model, keySpace, groups, scores, hasIndexes, fmt.Sprintf("step%d_reopen", step))
		}
	}

	// Final clean close + reopen verification.
	if err := mgr.Close(); err != nil {
		t.Fatalf("final mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("final db.Close: %v", err)
	}
	closed = true

	db, mgr, _ = openRelaxed()
	closed = false
	col, err = mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("final OpenCollection after reopen: %v", err)
	}
	verifyStoragefuzzCollectionParity(t, col, model, keySpace, groups, scores, hasIndexes, "final_reopen")
	if err := oracle.ValidateRecovered(model.SnapshotMap(), storagefuzz.RecoveryClean); err != nil {
		t.Fatalf("final_reopen: oracle diverged from model: %v", err)
	}
}

func runStoragefuzzTemplateGenContention(t *testing.T, workers, batchesPerWorker int) {
	t.Helper()
	dir := t.TempDir()
	openDB := func() (*backenddb.DB, *CollectionManager) {
		db, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			CommandWAL: true,
			Durability: backenddb.DurabilityWALOnRelaxed,
		})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		return db, NewCollectionManager(db)
	}

	db, mgr := openDB()
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = db.Close()
		}
	}()

	const colName = "sf_tv1_template_contention"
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

	var wg sync.WaitGroup
	errCh := make(chan error, workers+1)

	for w := 0; w < workers; w++ {
		workerID := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := 0; b < batchesPerWorker; b++ {
				id := fmt.Sprintf("w%d-b%d", workerID, b)
				// Distinct field name per (worker, batch) forces concurrent TD1T template creation.
				raw := fmt.Sprintf(`{"_id":%q,"worker":%d,"f_%d_%d":"v-%d-%d"}`, id, workerID, workerID, b, workerID, b)
				enc, encErr := EncodeTemplateV1DocumentJSON([]byte(raw))
				if encErr != nil {
					errCh <- fmt.Errorf("worker %d batch %d encode: %w", workerID, b, encErr)
					return
				}
				if _, insErr := col.InsertBatch([][]byte{[]byte(id)}, [][]byte{enc}); insErr != nil {
					errCh <- fmt.Errorf("worker %d batch %d InsertBatch: %w", workerID, b, insErr)
					return
				}
				// Periodically delete and reinsert the previous doc in this worker to mix buffered deletes + TD1I.
				if b > 0 && b%3 == 0 {
					prevID := fmt.Sprintf("w%d-b%d", workerID, b-1)
					if _, delErr := col.DeleteDocument([]byte(prevID)); delErr != nil {
						errCh <- fmt.Errorf("worker %d batch %d DeleteDocument(%s): %w", workerID, b, prevID, delErr)
						return
					}
					prevRaw := fmt.Sprintf(`{"_id":%q,"worker":%d,"f_%d_%d":"v-%d-%d","reins":true}`, prevID, workerID, workerID, b-1, workerID, b-1)
					prevEnc, encErr := EncodeTemplateV1DocumentJSON([]byte(prevRaw))
					if encErr != nil {
						errCh <- fmt.Errorf("worker %d batch %d re-encode: %w", workerID, b, encErr)
						return
					}
					if _, insErr := col.InsertBatch([][]byte{[]byte(prevID)}, [][]byte{prevEnc}); insErr != nil {
						errCh <- fmt.Errorf("worker %d batch %d re-insert(%s): %w", workerID, b, prevID, insErr)
						return
					}
				}
			}
		}()
	}

	// Concurrent flusher/reader exercising template-generation contention under -race.
	stopCh := make(chan struct{})
	var flusherWG sync.WaitGroup
	flusherWG.Add(1)
	go func() {
		defer flusherWG.Done()
		for {
			select {
			case <-stopCh:
				return
			default:
				if flushErr := col.Flush(); flushErr != nil {
					errCh <- fmt.Errorf("concurrent Flush: %w", flushErr)
					return
				}
				if _, findErr := col.FindByIndexValue("worker_1", int64(0)); findErr != nil {
					errCh <- fmt.Errorf("concurrent FindByIndexValue: %w", findErr)
					return
				}
			}
		}
	}()

	wg.Wait()
	close(stopCh)
	flusherWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("template contention worker error: %v", err)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	closed = true

	// Reopen and verify every template-v1 doc + secondary index parity.
	db, mgr = openDB()
	closed = false
	col, err = mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	for w := 0; w < workers; w++ {
		wantIDs := make(map[string]struct{}, batchesPerWorker)
		for b := 0; b < batchesPerWorker; b++ {
			id := fmt.Sprintf("w%d-b%d", w, b)
			wantIDs[id] = struct{}{}
			raw, found, err := col.GetInto([]byte(id), nil)
			if err != nil || !found {
				t.Fatalf("reopened GetInto(%s) = (found=%v, err=%v)", id, found, err)
			}
			jsonBytes, err := mat.MaterializeJSONInto(nil, raw)
			if err != nil {
				t.Fatalf("reopened MaterializeJSONInto(%s): %v", id, err)
			}
			wantField := fmt.Sprintf(`"f_%d_%d":"v-%d-%d"`, w, b, w, b)
			if !bytesContains(jsonBytes, []byte(wantField)) {
				t.Fatalf("reopened doc %s materialized=%s, want %s", id, string(jsonBytes), wantField)
			}
		}
		gotIDs, err := col.FindByIndexValue("worker_1", int64(w))
		if err != nil {
			t.Fatalf("reopened FindByIndexValue(worker_1=%d): %v", w, err)
		}
		assertIndexSetEquals(t, fmt.Sprintf("reopened worker_1=%d", w), gotIDs, wantIDs)
	}
}

func runStoragefuzzNativeBorrowedBackendLifecycle(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	const colName = "sf_native_borrowed"

	openNative := func() (*treedb.DB, *CollectionManager) {
		opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, dir)
		database, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open(OptionsForSemantic): %v", err)
		}
		backend, err := database.NativeSemanticBackend()
		if err != nil {
			_ = database.Close()
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		return database, NewCollectionManager(backend)
	}

	database, mgr := openNative()
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = database.Close()
		}
	}()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: colName,
		Options: CollectionOptions{
			DocumentFormat:        DocumentFormatTemplateV1,
			BufferedIndexedWrites: true,
		},
		Indexes: []IndexDefinition{
			{Name: "group_1", Field: "group", ValueType: IndexValueBSONOrderedV2},
			{Name: "score_1", Field: "score", ValueType: IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	keySpace := []string{"n-001", "n-002", "n-003", "n-004"}
	groups := []string{"alpha", "beta"}
	scores := []int64{10, 20, 30}
	model := storagefuzz.NewModel()

	docs := []storagefuzzDoc{
		{ID: "n-001", Group: "alpha", Score: 10, Priority: 1, Tag: 1},
		{ID: "n-002", Group: "beta", Score: 20, Priority: 2, Tag: 2},
		{ID: "n-003", Group: "alpha", Score: 30, Priority: 3, Tag: 3},
		{ID: "n-004", Group: "beta", Score: 10, Priority: 4, Tag: 4},
	}
	ids := make([][]byte, len(docs))
	encoded := make([][]byte, len(docs))
	for i, d := range docs {
		ids[i] = []byte(d.ID)
		encoded[i] = mustEncodeTemplateV1JSON(t, string(d.canonicalJSON()))
		model.Set([]byte(d.ID), d.canonicalJSON())
	}
	if _, err := col.InsertBatch(ids, encoded); err != nil {
		t.Fatalf("native InsertBatch: %v", err)
	}
	if _, err := col.MutateDocument([]byte("n-002"), DocumentMutation{
		Ops: []FieldMutation{
			{Op: FieldOpSet, Path: "group", Value: FieldString("alpha")},
			{Op: FieldOpSet, Path: "score", Value: FieldInt64(30)},
		},
	}, MutateOptions{}); err != nil {
		t.Fatalf("native MutateDocument: %v", err)
	}
	docs[1].Group = "alpha"
	docs[1].Score = 30
	model.Set([]byte(docs[1].ID), docs[1].canonicalJSON())

	if deleted, err := col.DeleteDocument([]byte("n-004")); err != nil || !deleted {
		t.Fatalf("native DeleteDocument(n-004) = (%v, %v), want (true, nil)", deleted, err)
	}
	model.Delete([]byte("n-004"))

	verifyStoragefuzzCollectionParity(t, col, model, keySpace, groups, scores, true, "native_before_close")

	// Borrowed-backend close contract: close CollectionManager and public treedb.DB
	// (never call backend.Close() directly).
	if err := mgr.FlushAll(); err != nil {
		t.Fatalf("native mgr.FlushAll: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("native mgr.Close: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("native database.Close: %v", err)
	}
	closed = true

	// Reopen through public treedb.Open -> NativeSemanticBackend and verify full parity.
	database, mgr = openNative()
	closed = false
	col, err = mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("native OpenCollection after reopen: %v", err)
	}
	verifyStoragefuzzCollectionParity(t, col, model, keySpace, groups, scores, true, "native_after_reopen")
}

// TestStorageCollectionsSmoke is the fast, CI-safe (<5s under -race) storagefuzz
// entrypoint covering Fixture A (#6336 buffered relaxed writes, template-gen
// contention, native borrowed-backend lifecycle) and Fixture B (ColumnAssetGC
// reachability, pins, unknown-segment fail-closed refusal, concurrent compact).
func TestStorageCollectionsSmoke(t *testing.T) {
	t.Run("BufferedRelaxedWrites/no_index", func(t *testing.T) {
		runStoragefuzzBufferedRelaxedFixture(t, 635301, 24, false)
	})
	t.Run("BufferedRelaxedWrites/2_indexes", func(t *testing.T) {
		runStoragefuzzBufferedRelaxedFixture(t, 635302, 24, true)
	})
	t.Run("TemplateGenContention", func(t *testing.T) {
		runStoragefuzzTemplateGenContention(t, 4, 6)
	})
	t.Run("NativeBorrowedBackendLifecycle", func(t *testing.T) {
		runStoragefuzzNativeBorrowedBackendLifecycle(t)
	})
	t.Run("ColumnAssetGC", func(t *testing.T) {
		runStorageCollectionsAssetSmoke(t)
	})
}

// TestStorageCollectionsStress runs heavier stateful fuzzing and concurrent
// compaction/GC cycles when TREEDB_STORAGEFUZZ_STRESS=1 is set.
func TestStorageCollectionsStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run heavy collections storagefuzz stress")
	}
	t.Run("BufferedRelaxedWrites/no_index", func(t *testing.T) {
		runStoragefuzzBufferedRelaxedFixture(t, 635311, 200, false)
	})
	t.Run("BufferedRelaxedWrites/2_indexes", func(t *testing.T) {
		runStoragefuzzBufferedRelaxedFixture(t, 635312, 200, true)
	})
	t.Run("TemplateGenContention", func(t *testing.T) {
		runStoragefuzzTemplateGenContention(t, 6, 16)
	})
	t.Run("ColumnAssetGC", func(t *testing.T) {
		runStorageCollectionsAssetStress(t)
	})
}
