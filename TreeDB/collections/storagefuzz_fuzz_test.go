package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
)

type storagefuzzRichDoc struct {
	ID       string `json:"_id"`
	Group    string `json:"group"`
	Score    int64  `json:"score"`
	Priority int64  `json:"priority"`
	Tag      int64  `json:"tag"`
	Code     string `json:"code"`
	Body     string `json:"body"`
	Extra    string `json:"extra,omitempty"`
}

func (d storagefuzzRichDoc) canonicalJSON() []byte {
	b, err := json.Marshal(d)
	if err != nil {
		panic(fmt.Sprintf("marshal storagefuzzRichDoc: %v", err))
	}
	return b
}

func mustParseStoragefuzzRichDoc(tb testing.TB, raw []byte) storagefuzzRichDoc {
	tb.Helper()
	var doc storagefuzzRichDoc
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		tb.Fatalf("strict unmarshal materialized rich doc %q: %v", string(raw), err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		tb.Fatalf("unexpected trailing JSON data in materialized rich doc %q: %v", string(raw), err)
	}
	return doc
}

func assertStoragefuzzFindAndModifyPreimage(tb testing.TB, raw []byte, want storagefuzzRichDoc, label string) {
	tb.Helper()
	if len(raw) == 0 {
		tb.Fatalf("%s: expected non-empty FindAndModify preimage document for %s", label, want.ID)
	}
	got := mustParseStoragefuzzRichDoc(tb, raw)
	if string(got.canonicalJSON()) != string(want.canonicalJSON()) {
		tb.Fatalf("%s: FindAndModify preimage=%s, want %s", label, string(got.canonicalJSON()), string(want.canonicalJSON()))
	}
}

func listStoragefuzzTCASegments(tb testing.TB, rootDir string) map[string]struct{} {
	tb.Helper()
	out := make(map[string]struct{})
	if rootDir == "" {
		return out
	}
	if _, err := os.Stat(rootDir); errors.Is(err, os.ErrNotExist) {
		return out
	}
	err := filepath.WalkDir(rootDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".tca") {
			out[filepath.Clean(path)] = struct{}{}
		}
		return nil
	})
	if err != nil {
		tb.Fatalf("walk .tca segments under %s: %v", rootDir, err)
	}
	return out
}

func assertStoragefuzzTCASegmentSetEquals(tb testing.TB, label string, got, want map[string]struct{}) {
	tb.Helper()
	if len(got) != len(want) {
		tb.Fatalf("%s: .tca file count=%d (%v), want %d (%v)", label, len(got), storagefuzzSortedKeys(got), len(want), storagefuzzSortedKeys(want))
	}
	for path := range want {
		if _, ok := got[path]; !ok {
			tb.Fatalf("%s: expected .tca file %s missing (got=%v)", label, path, storagefuzzSortedKeys(got))
		}
	}
}

func verifyStoragefuzzColumnAssetGCFiles(
	tb testing.TB,
	rootDir string,
	beforeTCA map[string]struct{},
	plan ColumnAssetReachabilityPlan,
	gcStats ColumnAssetGCStats,
	exactDeleteSupported bool,
	label string,
) {
	tb.Helper()
	afterTCA := listStoragefuzzTCASegments(tb, rootDir)
	if !exactDeleteSupported {
		assertStoragefuzzTCASegmentSetEquals(tb, label+":dry_run_tca_unchanged", afterTCA, beforeTCA)
		if gcStats.SegmentsDeleted != 0 || gcStats.BytesDeleted != 0 {
			tb.Fatalf("%s: dry-run ColumnAssetGC deleted segments: %+v", label, gcStats)
		}
		if plan.Segments.Reclaimable > 0 && gcStats.SegmentsEligible != plan.Segments.Reclaimable {
			tb.Fatalf("%s: dry-run SegmentsEligible=%d, want %d", label, gcStats.SegmentsEligible, plan.Segments.Reclaimable)
		}
		return
	}

	expectedDeleted := make(map[string]struct{})
	for _, seg := range gcStats.Plan.SegmentEntries {
		segPath, err := columnAssetSegmentPath(rootDir, ColumnAssetRef{
			Namespace: gcStats.Plan.Namespace,
			FileID:    seg.FileID,
		})
		if err != nil {
			tb.Fatalf("%s: columnAssetSegmentPath(file=%d): %v", label, seg.FileID, err)
		}
		cleanPath := filepath.Clean(segPath)
		if seg.Status == ColumnAssetReachabilitySegmentReclaimable {
			expectedDeleted[cleanPath] = struct{}{}
			if _, stillPresent := afterTCA[cleanPath]; stillPresent {
				tb.Fatalf("%s: reclaimable .tca segment %s still present after ColumnAssetGC", label, cleanPath)
			}
		} else {
			if _, present := afterTCA[cleanPath]; !present {
				tb.Fatalf("%s: live/referenced .tca segment %s (status=%v) was deleted by ColumnAssetGC", label, cleanPath, seg.Status)
			}
		}
	}
	if len(expectedDeleted) != gcStats.SegmentsDeleted {
		tb.Fatalf("%s: ColumnAssetGC SegmentsDeleted=%d, want %d reclaimable segments", label, gcStats.SegmentsDeleted, len(expectedDeleted))
	}
	wantAfter := make(map[string]struct{}, len(beforeTCA))
	for path := range beforeTCA {
		if _, del := expectedDeleted[path]; !del {
			wantAfter[path] = struct{}{}
		}
	}
	assertStoragefuzzTCASegmentSetEquals(tb, label+":post_gc_tca_set", afterTCA, wantAfter)
}

type storagefuzzMode uint8

const (
	storagefuzzModeStrictJSONIndexes storagefuzzMode = iota
	storagefuzzModeBufferedRelaxedTV1Indexes
	storagefuzzModeBufferedRelaxedTV1Unique
	storagefuzzModeColumnShreddedAssets
	storagefuzzModeCount
)

const (
	sfOpInsertBatch uint8 = iota
	sfOpUpdate
	sfOpDeleteDocument
	sfOpDeleteBatch
	sfOpFindAndModifyRemove
	sfOpFindAndModifyMutate
	sfOpLookupIndexes
	sfOpFlush
	sfOpCompactAndGC
	sfOpReopen
	sfOpCount
)

type storagefuzzCursor struct {
	data []byte
	pos  int
}

func (c *storagefuzzCursor) hasMore() bool {
	return c.pos < len(c.data)
}

func (c *storagefuzzCursor) nextByte() byte {
	if c.pos >= len(c.data) {
		return 0
	}
	b := c.data[c.pos]
	c.pos++
	return b
}

var (
	storagefuzzFuzzGroups = []string{"g0", "g1", "g2"}
	storagefuzzFuzzScores = []int64{10, 20, 30}
	storagefuzzFuzzWords  = []string{"alpha", "bravo", "charlie", "delta"}
)

func storagefuzzFuzzKeySpace() []string {
	const n = 8
	keys := make([]string, n)
	for i := 0; i < n; i++ {
		keys[i] = fmt.Sprintf("k-%03d", i)
	}
	return keys
}

func storagefuzzFuzzCodes() []string {
	const n = 10
	codes := make([]string, n)
	for i := 0; i < n; i++ {
		codes[i] = fmt.Sprintf("c-%02d", i)
	}
	return codes
}

func storagefuzzFuzzBody(a, b byte) string {
	w1 := storagefuzzFuzzWords[int(a)%len(storagefuzzFuzzWords)]
	w2 := storagefuzzFuzzWords[int(b)%len(storagefuzzFuzzWords)]
	if w1 == w2 {
		return w1
	}
	return w1 + " " + w2
}

type storagefuzzModeSpec struct {
	mode               storagefuzzMode
	durability         backenddb.DurabilityMode
	templateV1         bool
	bufferedIndexed    bool
	columnShredded     bool
	hasGroupIndex      bool
	hasScoreIndex      bool
	hasUniqueCodeIndex bool
	hasTextBodyIndex   bool
}

func storagefuzzSpecFromHeader(header byte) storagefuzzModeSpec {
	mode := storagefuzzMode(header % byte(storagefuzzModeCount))
	switch mode {
	case storagefuzzModeStrictJSONIndexes:
		return storagefuzzModeSpec{
			mode:               mode,
			durability:         backenddb.DurabilityDurable,
			hasGroupIndex:      true,
			hasScoreIndex:      true,
			hasUniqueCodeIndex: true,
			hasTextBodyIndex:   true,
		}
	case storagefuzzModeBufferedRelaxedTV1Indexes:
		return storagefuzzModeSpec{
			mode:            mode,
			durability:      backenddb.DurabilityWALOnRelaxed,
			templateV1:      true,
			bufferedIndexed: true,
			hasGroupIndex:   true,
			hasScoreIndex:   true,
		}
	case storagefuzzModeBufferedRelaxedTV1Unique:
		return storagefuzzModeSpec{
			mode:               mode,
			durability:         backenddb.DurabilityWALOnRelaxed,
			templateV1:         true,
			bufferedIndexed:    true,
			hasGroupIndex:      true,
			hasUniqueCodeIndex: true,
		}
	default:
		return storagefuzzModeSpec{
			mode:           storagefuzzModeColumnShreddedAssets,
			durability:     backenddb.DurabilityDurable,
			columnShredded: true,
		}
	}
}

func encodeStoragefuzzRichDoc(tb testing.TB, spec storagefuzzModeSpec, doc storagefuzzRichDoc) []byte {
	tb.Helper()
	raw := doc.canonicalJSON()
	if spec.templateV1 {
		return mustEncodeTemplateV1JSON(tb, string(raw))
	}
	return raw
}

func verifyStoragefuzzRichParity(
	tb testing.TB,
	col *Collection,
	spec storagefuzzModeSpec,
	model *storagefuzz.Model,
	docsMap map[string]storagefuzzRichDoc,
	keySpace []string,
	codes []string,
	label string,
) {
	tb.Helper()

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		tb.Fatalf("%s: NewStoredDocumentJSONMaterializer: %v", label, err)
	}
	defer func() { _ = mat.Close() }()

	gotMap := make(map[string][]byte, len(docsMap))
	wantByGroup := make(map[string]map[string]struct{}, len(storagefuzzFuzzGroups))
	wantByScore := make(map[int64]map[string]struct{}, len(storagefuzzFuzzScores))
	wantByCode := make(map[string]map[string]struct{}, len(codes))
	wantByWord := make(map[string]map[string]struct{}, len(storagefuzzFuzzWords))
	for _, g := range storagefuzzFuzzGroups {
		wantByGroup[g] = make(map[string]struct{})
	}
	for _, s := range storagefuzzFuzzScores {
		wantByScore[s] = make(map[string]struct{})
	}
	for _, c := range codes {
		wantByCode[c] = make(map[string]struct{})
	}
	for _, w := range storagefuzzFuzzWords {
		wantByWord[w] = make(map[string]struct{})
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
		doc := mustParseStoragefuzzRichDoc(tb, jsonBytes)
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
		if _, ok := wantByCode[doc.Code]; !ok {
			wantByCode[doc.Code] = make(map[string]struct{})
		}
		wantByCode[doc.Code][id] = struct{}{}
		for _, tok := range strings.Fields(doc.Body) {
			if _, ok := wantByWord[tok]; !ok {
				wantByWord[tok] = make(map[string]struct{})
			}
			wantByWord[tok][id] = struct{}{}
		}
	}

	if err := model.EqualMap(gotMap); err != nil {
		tb.Fatalf("%s: primary state mismatch vs model: %v", label, err)
	}
	if len(gotMap) != len(docsMap) {
		tb.Fatalf("%s: primary doc count=%d, want %d", label, len(gotMap), len(docsMap))
	}

	if est, err := col.EstimatedDocumentCount(); err != nil {
		tb.Fatalf("%s: EstimatedDocumentCount: %v", label, err)
	} else if est != int64(len(docsMap)) {
		tb.Fatalf("%s: EstimatedDocumentCount=%d, want %d", label, est, len(docsMap))
	}

	if spec.hasGroupIndex {
		for _, g := range storagefuzzFuzzGroups {
			idxIDs, err := col.FindByIndexValue("group_1", g)
			if err != nil {
				tb.Fatalf("%s: FindByIndexValue(group_1=%q): %v", label, g, err)
			}
			assertIndexSetEquals(tb, label+":group_1="+g, idxIDs, wantByGroup[g])
		}
	}
	if spec.hasScoreIndex {
		for _, s := range storagefuzzFuzzScores {
			idxIDs, err := col.FindByIndexValue("score_1", s)
			if err != nil {
				tb.Fatalf("%s: FindByIndexValue(score_1=%d): %v", label, s, err)
			}
			assertIndexSetEquals(tb, fmt.Sprintf("%s:score_1=%d", label, s), idxIDs, wantByScore[s])
		}
	}
	if spec.hasUniqueCodeIndex {
		for _, c := range codes {
			idxIDs, err := col.FindByIndexValue("code_unique", c)
			if err != nil {
				tb.Fatalf("%s: FindByIndexValue(code_unique=%q): %v", label, c, err)
			}
			assertIndexSetEquals(tb, label+":code_unique="+c, idxIDs, wantByCode[c])
		}
	}
	if spec.hasTextBodyIndex {
		for _, w := range storagefuzzFuzzWords {
			resp, err := col.SearchText(TextSearchOptions{
				IndexName: "body_text",
				Query:     w,
				TopK:      32,
			})
			if err != nil {
				tb.Fatalf("%s: SearchText(body_text=%q): %v", label, w, err)
			}
			gotIDs := make([][]byte, 0, len(resp.Results))
			for _, hit := range resp.Results {
				gotIDs = append(gotIDs, hit.DocumentID)
			}
			assertIndexSetEquals(tb, label+":body_text="+w, gotIDs, wantByWord[w])
		}
	}
}

func runStoragefuzzCollectionsProgram(t *testing.T, data []byte) {
	t.Helper()
	if len(data) == 0 {
		return
	}
	if len(data) > 64 {
		data = data[:64]
	}
	ctx := context.Background()
	cur := &storagefuzzCursor{data: data}
	spec := storagefuzzSpecFromHeader(cur.nextByte())
	dir := t.TempDir()
	const colName = "sf_fuzz_col"
	exactDeleteSupported := rootpublication.StableRelativeNamespaceSupported()

	openDB := func() (*backenddb.DB, *CollectionManager) {
		db, err := backenddb.Open(backenddb.Options{
			Dir:                    dir,
			CommandWAL:             true,
			Durability:             spec.durability,
			DisableBackgroundPrune: spec.columnShredded,
		})
		if err != nil {
			t.Fatalf("backenddb.Open(mode=%d): %v", spec.mode, err)
		}
		return db, NewCollectionManager(db)
	}

	db, mgr := openDB()
	closed := false
	defer func() {
		if !closed {
			if err := mgr.Close(); err != nil {
				t.Errorf("cleanup mgr.Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Errorf("cleanup db.Close: %v", err)
			}
		}
	}()

	meta := &CollectionMeta{
		Name: colName,
	}
	if spec.templateV1 {
		meta.Options.DocumentFormat = DocumentFormatTemplateV1
	}
	if spec.bufferedIndexed {
		meta.Options.BufferedIndexedWrites = true
		meta.Options.DisableBufferedIndexedAsyncFlush = true
	}
	if spec.columnShredded {
		meta.Options.PrimaryLayout = PrimaryLayoutColumnShredded
		meta.Options.ColumnStore = &ColumnStoreConfig{
			Enabled: true,
			Columns: []ColumnStoreColumn{
				{Name: "score", Path: "score", ValueType: ColumnStoreValueInt64},
				{Name: "group", Path: "group", ValueType: ColumnStoreValueString},
				{Name: "code", Path: "code", ValueType: ColumnStoreValueString},
			},
			RetainedPayload:         ColumnRetainedPayloadNonColumn,
			RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
		}
	}
	if spec.hasGroupIndex {
		meta.Indexes = append(meta.Indexes, IndexDefinition{
			Name:      "group_1",
			Field:     "group",
			ValueType: IndexValueBSONOrderedV2,
		})
	}
	if spec.hasScoreIndex {
		meta.Indexes = append(meta.Indexes, IndexDefinition{
			Name:      "score_1",
			Field:     "score",
			ValueType: IndexValueBSONOrderedV2,
		})
	}
	if spec.hasUniqueCodeIndex {
		meta.Indexes = append(meta.Indexes, IndexDefinition{
			Name:      "code_unique",
			Field:     "code",
			ValueType: IndexValueBSONOrderedV2,
			Unique:    true,
		})
	}
	if spec.hasTextBodyIndex {
		meta.TextIndexes = append(meta.TextIndexes, TextIndexDefinition{
			Name:     "body_text",
			Analyzer: TextAnalyzerSimple,
			Fields:   []TextIndexField{{Field: "body"}},
		})
	}

	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection(mode=%d): %v", spec.mode, err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection(mode=%d): %v", spec.mode, err)
	}

	keySpace := storagefuzzFuzzKeySpace()
	codes := storagefuzzFuzzCodes()
	model := storagefuzz.NewModel()
	docsMap := make(map[string]storagefuzzRichDoc, len(keySpace))
	nextPriority := int64(100)
	nextTag := int64(1)
	var allSuperseded []ColumnAssetRef
	hasColumnWrites := false

	codeInUseByOther := func(code, excludeID string) bool {
		for id, d := range docsMap {
			if id != excludeID && d.Code == code {
				return true
			}
		}
		return false
	}

	const (
		maxOps      = 12
		maxCompacts = 2
		maxReopens  = 1
	)
	compactsDone := 0
	reopensDone := 0
	for step := 0; step < maxOps && cur.hasMore(); step++ {
		op := cur.nextByte() % sfOpCount
		arg1 := cur.nextByte()
		arg2 := cur.nextByte()

		switch op {
		case sfOpInsertBatch:
			batchLen := 1 + int(arg1%3)
			batchIDs := make([][]byte, 0, batchLen)
			batchDocs := make([][]byte, 0, batchLen)
			batchStructs := make([]storagefuzzRichDoc, 0, batchLen)
			seenIDs := make(map[string]struct{}, batchLen)
			seenCodes := make(map[string]struct{}, batchLen)
			expectIntraBatchDupID := false
			expectPersistedDocExists := false
			expectUniqueConflict := false

			for j := 0; j < batchLen; j++ {
				kb := arg2
				cb := arg1
				if j > 0 {
					kb = cur.nextByte()
					cb = cur.nextByte()
				}
				id := keySpace[int(kb)%len(keySpace)]
				if _, dup := seenIDs[id]; dup {
					expectIntraBatchDupID = true
				}
				if _, exists := docsMap[id]; exists {
					expectPersistedDocExists = true
				}
				seenIDs[id] = struct{}{}

				code := codes[int(cb)%len(codes)]
				if spec.hasUniqueCodeIndex {
					if _, dupCode := seenCodes[code]; dupCode || codeInUseByOther(code, "") {
						expectUniqueConflict = true
					}
				}
				seenCodes[code] = struct{}{}

				nextPriority++
				nextTag++
				extra := ""
				if (cb>>4)&1 == 1 {
					extra = fmt.Sprintf("x-%d", nextTag)
				}
				doc := storagefuzzRichDoc{
					ID:       id,
					Group:    storagefuzzFuzzGroups[int(kb>>4)%len(storagefuzzFuzzGroups)],
					Score:    storagefuzzFuzzScores[int(cb>>2)%len(storagefuzzFuzzScores)],
					Priority: nextPriority,
					Tag:      nextTag,
					Code:     code,
					Body:     storagefuzzFuzzBody(kb, cb),
					Extra:    extra,
				}
				batchIDs = append(batchIDs, []byte(id))
				batchDocs = append(batchDocs, encodeStoragefuzzRichDoc(t, spec, doc))
				batchStructs = append(batchStructs, doc)
			}

			_, err := col.InsertBatch(batchIDs, batchDocs)
			if expectIntraBatchDupID || expectPersistedDocExists || expectUniqueConflict {
				if err == nil {
					t.Fatalf("step %d InsertBatch expected conflict (intraDup=%v exists=%v unique=%v), got nil",
						step, expectIntraBatchDupID, expectPersistedDocExists, expectUniqueConflict)
				}
				matchedExpected := (expectIntraBatchDupID && errors.Is(err, ErrDuplicateDocumentID)) ||
					(expectPersistedDocExists && errors.Is(err, ErrDocumentExists)) ||
					(expectUniqueConflict && errors.Is(err, ErrUniqueIndexConflict))
				if !matchedExpected {
					t.Fatalf("step %d InsertBatch expected specific conflict sentinel (intraDup=%v exists=%v unique=%v), got: %v",
						step, expectIntraBatchDupID, expectPersistedDocExists, expectUniqueConflict, err)
				}
				verifyStoragefuzzRichParity(t, col, spec, model, docsMap, keySpace, codes, fmt.Sprintf("step%d_post_rejected_insert", step))
				continue
			}
			if err != nil {
				t.Fatalf("step %d InsertBatch unexpected error: %v", step, err)
			}
			hasColumnWrites = true
			for _, d := range batchStructs {
				docsMap[d.ID] = d
				model.Set([]byte(d.ID), d.canonicalJSON())
			}

		case sfOpUpdate:
			id := keySpace[int(arg1)%len(keySpace)]
			curDoc, exists := docsMap[id]
			newCode := codes[int(arg2)%len(codes)]
			expectUniqueConflict := exists && spec.hasUniqueCodeIndex && codeInUseByOther(newCode, id)

			nextTag++
			updated := curDoc
			updated.ID = id
			updated.Group = storagefuzzFuzzGroups[int(arg1>>4)%len(storagefuzzFuzzGroups)]
			updated.Score = storagefuzzFuzzScores[int(arg2>>2)%len(storagefuzzFuzzScores)]
			updated.Tag = nextTag
			updated.Code = newCode
			updated.Body = storagefuzzFuzzBody(arg1, arg2)
			if (arg2>>5)&1 == 1 {
				updated.Extra = fmt.Sprintf("u-%d", nextTag)
			} else {
				updated.Extra = ""
			}
			encodedUpdated := encodeStoragefuzzRichDoc(t, spec, updated)

			matched, modified, err := col.Update([]byte(id), func([]byte) ([]byte, bool, error) {
				return encodedUpdated, true, nil
			})
			if expectUniqueConflict {
				if err == nil {
					t.Fatalf("step %d Update(%s) expected unique conflict on code %q, got nil", step, id, newCode)
				}
				if !errors.Is(err, ErrUniqueIndexConflict) {
					t.Fatalf("step %d Update(%s) expected ErrUniqueIndexConflict, got: %v", step, id, err)
				}
				verifyStoragefuzzRichParity(t, col, spec, model, docsMap, keySpace, codes, fmt.Sprintf("step%d_post_rejected_update", step))
				continue
			}
			if err != nil {
				t.Fatalf("step %d Update(%s) unexpected error: %v", step, id, err)
			}
			if matched != exists {
				t.Fatalf("step %d Update(%s) matched=%v, want %v", step, id, matched, exists)
			}
			if exists {
				if !modified {
					t.Fatalf("step %d Update(%s) modified=false, want true", step, id)
				}
				docsMap[id] = updated
				model.Set([]byte(id), updated.canonicalJSON())
			}

		case sfOpDeleteDocument:
			id := keySpace[int(arg1)%len(keySpace)]
			_, exists := docsMap[id]
			deleted, err := col.DeleteDocument([]byte(id))
			if err != nil {
				t.Fatalf("step %d DeleteDocument(%s): %v", step, id, err)
			}
			if deleted != exists {
				t.Fatalf("step %d DeleteDocument(%s) = %v, want %v", step, id, deleted, exists)
			}
			if exists {
				delete(docsMap, id)
				model.Delete([]byte(id))
			}

		case sfOpDeleteBatch:
			n := 1 + int(arg1%3)
			delIDs := make([][]byte, 0, n)
			seen := make(map[string]struct{}, n)
			wantDeleted := make([]string, 0, n)
			for j := 0; j < n; j++ {
				kb := arg2
				if j > 0 {
					kb = cur.nextByte()
				}
				id := keySpace[int(kb)%len(keySpace)]
				if _, dup := seen[id]; dup {
					continue
				}
				seen[id] = struct{}{}
				delIDs = append(delIDs, []byte(id))
				if _, exists := docsMap[id]; exists {
					wantDeleted = append(wantDeleted, id)
				}
			}
			gotDel, err := col.DeleteBatch(delIDs)
			if err != nil {
				t.Fatalf("step %d DeleteBatch: %v", step, err)
			}
			if gotDel != len(wantDeleted) {
				t.Fatalf("step %d DeleteBatch = %d, want %d", step, gotDel, len(wantDeleted))
			}
			for _, id := range wantDeleted {
				delete(docsMap, id)
				model.Delete([]byte(id))
			}

		case sfOpFindAndModifyRemove:
			var minID string
			var minPriority int64
			hasMin := false
			for id, doc := range docsMap {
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
			if err != nil {
				t.Fatalf("step %d FindAndModify(Remove): %v", step, err)
			}
			if res.Found != hasMin {
				t.Fatalf("step %d FindAndModify(Remove) found=%v, want %v", step, res.Found, hasMin)
			}
			if hasMin {
				assertStoragefuzzFindAndModifyPreimage(t, res.Document, docsMap[minID], fmt.Sprintf("step%d_fam_remove", step))
				delete(docsMap, minID)
				model.Delete([]byte(minID))
			}

		case sfOpFindAndModifyMutate:
			var maxID string
			var maxPriority int64
			hasMax := false
			for id, doc := range docsMap {
				if !hasMax || doc.Priority > maxPriority || (doc.Priority == maxPriority && id > maxID) {
					maxID = id
					maxPriority = doc.Priority
					hasMax = true
				}
			}
			nextTag++
			newGroup := storagefuzzFuzzGroups[int(arg1)%len(storagefuzzFuzzGroups)]
			newScore := storagefuzzFuzzScores[int(arg2)%len(storagefuzzFuzzScores)]
			newBody := storagefuzzFuzzBody(arg1, arg2)
			ops := []FieldMutation{
				{Op: FieldOpSet, Path: "group", Value: FieldString(newGroup)},
				{Op: FieldOpSet, Path: "score", Value: FieldInt64(newScore)},
				{Op: FieldOpSet, Path: "tag", Value: FieldInt64(nextTag)},
				{Op: FieldOpSet, Path: "body", Value: FieldString(newBody)},
			}
			res, err := col.FindAndModify(ctx, FindAndModifyRequest{
				Sort: &FindAndModifySort{Field: "priority", Descending: true},
				Mutation: &DocumentMutation{
					Ops: ops,
				},
			})
			if err != nil {
				t.Fatalf("step %d FindAndModify(Mutate): %v", step, err)
			}
			if res.Found != hasMax {
				t.Fatalf("step %d FindAndModify(Mutate) found=%v, want %v", step, res.Found, hasMax)
			}
			if hasMax {
				doc := docsMap[maxID]
				assertStoragefuzzFindAndModifyPreimage(t, res.Document, doc, fmt.Sprintf("step%d_fam_mutate", step))
				doc.Group = newGroup
				doc.Score = newScore
				doc.Tag = nextTag
				doc.Body = newBody
				docsMap[maxID] = doc
				model.Set([]byte(maxID), doc.canonicalJSON())
			}

		case sfOpLookupIndexes:
			verifyStoragefuzzRichParity(t, col, spec, model, docsMap, keySpace, codes, fmt.Sprintf("step%d_lookup", step))

		case sfOpFlush:
			if arg1&1 == 0 {
				if err := col.Flush(); err != nil {
					t.Fatalf("step %d Flush: %v", step, err)
				}
			} else {
				if err := mgr.FlushAll(); err != nil {
					t.Fatalf("step %d FlushAll: %v", step, err)
				}
			}
			if spec.bufferedIndexed {
				assertStoragefuzzWriteDomainFlushed(t, col, fmt.Sprintf("step%d_flush", step))
			}
			verifyStoragefuzzRichParity(t, col, spec, model, docsMap, keySpace, codes, fmt.Sprintf("step%d_post_flush", step))

		case sfOpCompactAndGC:
			if compactsDone >= maxCompacts {
				continue
			}
			compactsDone++
			if !spec.columnShredded {
				if err := mgr.FlushAll(); err != nil {
					t.Fatalf("step %d non-column FlushAll: %v", step, err)
				}
				if err := db.Checkpoint(); err != nil {
					t.Fatalf("step %d non-column Checkpoint: %v", step, err)
				}
				continue
			}
			if len(docsMap) == 0 && len(allSuperseded) == 0 {
				continue
			}

			if err := func() error {
				var olderView *CollectionReadView
				var pinnedDocs map[string]storagefuzzRichDoc
				if arg1&1 == 1 && len(docsMap) > 0 {
					pinnedDocs = make(map[string]storagefuzzRichDoc, len(docsMap))
					for id, d := range docsMap {
						pinnedDocs[id] = d
					}
					if err := db.Checkpoint(); err != nil {
						return fmt.Errorf("step %d pre-compact Checkpoint: %w", step, err)
					}
					var viewErr error
					olderView, viewErr = col.OpenCollectionReadView()
					if viewErr != nil {
						return fmt.Errorf("step %d OpenCollectionReadView: %w", step, viewErr)
					}
					defer func() {
						if olderView != nil {
							if closeErr := olderView.Close(); closeErr != nil {
								t.Errorf("step %d deferred olderView.Close: %v", step, closeErr)
							}
						}
					}()
				}

				mergeStats, compactErr := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
					MergeInsertOnlyParts:   true,
					TargetMergedPartRows:   DefaultTargetMergedPartRows,
					TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
				})
				if compactErr != nil {
					return fmt.Errorf("step %d ColumnStoreCompact: %w", step, compactErr)
				}
				if len(mergeStats.SupersededRefs) > 0 {
					allSuperseded = append(allSuperseded, mergeStats.SupersededRefs...)
				}

				if err := db.Checkpoint(); err != nil {
					return fmt.Errorf("step %d post-compact Checkpoint: %w", step, err)
				}
				if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
					return fmt.Errorf("step %d AdvanceColumnAssetDurableFallback: %w", step, err)
				}

				if olderView != nil {
					beforePinnedTCA := listStoragefuzzTCASegments(t, db.ColumnAssetRootDir())
					planPinned, err := col.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{
						Detailed:                              true,
						ProtectCandidateRefsForOlderSnapshots: true,
						CandidateRefs:                         mergeStats.SupersededRefs,
					})
					if err != nil {
						return fmt.Errorf("step %d PlanColumnAssetReachability(pinned): %w", step, err)
					}
					if !planPinned.Complete || planPinned.Segments.Unknown != 0 || planPinned.Segments.Missing != 0 {
						return fmt.Errorf("step %d pinned reachability incomplete: %+v", step, planPinned.Segments)
					}
					if len(mergeStats.SupersededRefs) > 0 {
						gcPinned, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
							DryRun:                   !exactDeleteSupported,
							TruncateUnpublishedTails: false,
							Detailed:                 true,
							CandidateRefs:            mergeStats.SupersededRefs,
						})
						if err != nil {
							return fmt.Errorf("step %d ColumnAssetGC(pinned): %w", step, err)
						}
						if gcPinned.SegmentsDeleted != 0 || gcPinned.SegmentsEligible != 0 {
							return fmt.Errorf("step %d ColumnAssetGC deleted/marked while pinned: deleted=%d eligible=%d",
								step, gcPinned.SegmentsDeleted, gcPinned.SegmentsEligible)
						}
						afterPinnedTCA := listStoragefuzzTCASegments(t, db.ColumnAssetRootDir())
						assertStoragefuzzTCASegmentSetEquals(t, fmt.Sprintf("step%d_pinned_tca_unchanged", step), afterPinnedTCA, beforePinnedTCA)
					}
					for _, id := range keySpace {
						wantDoc, ok := pinnedDocs[id]
						if !ok {
							continue
						}
						raw, _, found, readErr := olderView.GetIntoWithFormat([]byte(id), nil)
						if readErr != nil || !found || len(raw) == 0 {
							return fmt.Errorf("step %d pinned olderView.GetIntoWithFormat(%s) = (len=%d, found=%v, err=%v)",
								step, id, len(raw), found, readErr)
						}
						gotDoc := mustParseStoragefuzzRichDoc(t, raw)
						if string(gotDoc.canonicalJSON()) != string(wantDoc.canonicalJSON()) {
							return fmt.Errorf("step %d pinned olderView doc(%s)=%s, want %s",
								step, id, string(gotDoc.canonicalJSON()), string(wantDoc.canonicalJSON()))
						}
					}
					closeErr := olderView.Close()
					olderView = nil
					if closeErr != nil {
						return fmt.Errorf("step %d olderView.Close: %w", step, closeErr)
					}
				}
				return nil
			}(); err != nil {
				t.Fatal(err)
			}

			plan, err := col.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{
				Detailed:      true,
				CandidateRefs: allSuperseded,
			})
			if err != nil {
				if !hasColumnWrites && errors.Is(err, errColumnPhysicalNoActiveManifest) {
					continue
				}
				t.Fatalf("step %d PlanColumnAssetReachability: %v", step, err)
			}
			if !plan.Complete || plan.Segments.Unknown != 0 || plan.Segments.Missing != 0 {
				t.Fatalf("step %d reachability plan not clean: %+v", step, plan.Segments)
			}

			beforeTCA := listStoragefuzzTCASegments(t, db.ColumnAssetRootDir())
			gcOpts := ColumnAssetGCOptions{
				DryRun:                   !exactDeleteSupported,
				TruncateUnpublishedTails: false,
				Detailed:                 true,
				CandidateRefs:            allSuperseded,
			}
			gcStats, err := col.ColumnAssetGC(ctx, gcOpts)
			if err != nil {
				t.Fatalf("step %d ColumnAssetGC: %v", step, err)
			}
			if !gcStats.Plan.Complete || gcStats.Plan.Segments.Unknown != 0 || gcStats.Plan.Segments.Missing != 0 {
				t.Fatalf("step %d ColumnAssetGC plan not clean: %+v", step, gcStats.Plan.Segments)
			}
			verifyStoragefuzzColumnAssetGCFiles(t, db.ColumnAssetRootDir(), beforeTCA, plan, gcStats, exactDeleteSupported, fmt.Sprintf("step%d_gc", step))
			if !gcOpts.DryRun && gcStats.SegmentsDeleted > 0 {
				deletedFileIDs := make(map[uint32]struct{}, gcStats.SegmentsDeleted)
				for _, seg := range gcStats.Plan.SegmentEntries {
					if seg.Status == ColumnAssetReachabilitySegmentReclaimable {
						deletedFileIDs[seg.FileID] = struct{}{}
					}
				}
				remaining := allSuperseded[:0]
				for _, ref := range allSuperseded {
					if _, deleted := deletedFileIDs[ref.FileID]; !deleted {
						remaining = append(remaining, ref)
					}
				}
				allSuperseded = remaining
			}
			verifyStoragefuzzRichParity(t, col, spec, model, docsMap, keySpace, codes, fmt.Sprintf("step%d_post_compact_gc", step))

		case sfOpReopen:
			if reopensDone >= maxReopens {
				continue
			}
			reopensDone++
			if err := mgr.Close(); err != nil {
				t.Fatalf("step %d mgr.Close: %v", step, err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("step %d db.Close: %v", step, err)
			}
			closed = true

			db, mgr = openDB()
			closed = false
			col, err = mgr.OpenCollection(colName)
			if err != nil {
				t.Fatalf("step %d OpenCollection after reopen: %v", step, err)
			}
			verifyStoragefuzzRichParity(t, col, spec, model, docsMap, keySpace, codes, fmt.Sprintf("step%d_reopen", step))
		}
	}

	if spec.columnShredded && len(allSuperseded) > 0 {
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("final Checkpoint: %v", err)
		}
		if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			t.Fatalf("final AdvanceColumnAssetDurableFallback: %v", err)
		}
		beforeFinalTCA := listStoragefuzzTCASegments(t, db.ColumnAssetRootDir())
		gcFinalOpts := ColumnAssetGCOptions{
			DryRun:                   !exactDeleteSupported,
			TruncateUnpublishedTails: false,
			Detailed:                 true,
			CandidateRefs:            allSuperseded,
		}
		gcFinal, err := col.ColumnAssetGC(ctx, gcFinalOpts)
		if err != nil {
			t.Fatalf("final ColumnAssetGC: %v", err)
		}
		if !gcFinal.Plan.Complete || gcFinal.Plan.Segments.Unknown != 0 || gcFinal.Plan.Segments.Missing != 0 {
			t.Fatalf("final ColumnAssetGC plan not clean: %+v", gcFinal.Plan.Segments)
		}
		verifyStoragefuzzColumnAssetGCFiles(t, db.ColumnAssetRootDir(), beforeFinalTCA, gcFinal.Plan, gcFinal, exactDeleteSupported, "final_gc")
		if !gcFinalOpts.DryRun && gcFinal.SegmentsDeleted > 0 {
			deletedFileIDs := make(map[uint32]struct{}, gcFinal.SegmentsDeleted)
			for _, seg := range gcFinal.Plan.SegmentEntries {
				if seg.Status == ColumnAssetReachabilitySegmentReclaimable {
					deletedFileIDs[seg.FileID] = struct{}{}
				}
			}
			remaining := allSuperseded[:0]
			for _, ref := range allSuperseded {
				if _, deleted := deletedFileIDs[ref.FileID]; !deleted {
					remaining = append(remaining, ref)
				}
			}
			allSuperseded = remaining
		}
	}

	// Final clean close + reopen + full document/index/reachability parity check.
	if err := mgr.Close(); err != nil {
		t.Fatalf("final mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("final db.Close: %v", err)
	}
	closed = true

	db, mgr = openDB()
	closed = false
	col, err = mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("final OpenCollection after reopen: %v", err)
	}
	verifyStoragefuzzRichParity(t, col, spec, model, docsMap, keySpace, codes, "final_reopen")

	if spec.columnShredded {
		reopenPlan, err := col.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{
			Detailed:      true,
			CandidateRefs: allSuperseded,
		})
		if err != nil {
			if !hasColumnWrites && errors.Is(err, errColumnPhysicalNoActiveManifest) {
				return
			}
			t.Fatalf("final PlanColumnAssetReachability: %v", err)
		}
		if !reopenPlan.Complete || reopenPlan.Segments.Unknown != 0 || reopenPlan.Segments.Missing != 0 {
			t.Fatalf("final reopen reachability plan not clean: %+v", reopenPlan.Segments)
		}
	}
}

func FuzzStorageCollections(f *testing.F) {
	// Seed 0: Strict JSON + secondary + unique + text indexes (insert, conflict, update, findAndModify, lookup, delete, flush, reopen).
	f.Add([]byte{
		byte(storagefuzzModeStrictJSONIndexes),
		sfOpInsertBatch, 0x02, 0x00, 0x01, 0x01, 0x02, 0x03, // batchLen=3: k-000(c-02), k-001(c-01), k-002(c-03)
		sfOpInsertBatch, 0x00, 0x00, // batchLen=1: k-000 -> ErrDocumentExists
		sfOpUpdate, 0x01, 0x05,
		sfOpFindAndModifyMutate, 0x02, 0x03,
		sfOpLookupIndexes, 0x00, 0x00,
		sfOpFindAndModifyRemove, 0x00, 0x00,
		sfOpDeleteDocument, 0x01, 0x00,
		sfOpDeleteBatch, 0x01, 0x02, 0x03,
		sfOpFlush, 0x01, 0x00,
		sfOpReopen, 0x00, 0x00,
	})

	// Seed 1: #6336 Buffered relaxed TemplateV1 + 2 secondary indexes (TD1I insert, update, buffered deletes, lookup while buffered, flush, reopen).
	f.Add([]byte{
		byte(storagefuzzModeBufferedRelaxedTV1Indexes),
		sfOpInsertBatch, 0x11, 0x00, 0x01, 0x11, 0x02, 0x02, // batchLen=3 (0x11%3==2): k-000, k-001, k-002
		sfOpLookupIndexes, 0x00, 0x00,
		sfOpUpdate, 0x00, 0x24,
		sfOpDeleteDocument, 0x01, 0x00,
		sfOpFindAndModifyRemove, 0x00, 0x00,
		sfOpLookupIndexes, 0x00, 0x00,
		sfOpInsertBatch, 0x12, 0x01, // batchLen=1 (0x12%3==0): reinsert k-001 while buffered
		sfOpFlush, 0x00, 0x00,
		sfOpReopen, 0x00, 0x00,
	})

	// Seed 2: #6336 Buffered relaxed TemplateV1 + unique index (insert, unique conflict, delete+reinsert code reuse, flushAll, reopen).
	f.Add([]byte{
		byte(storagefuzzModeBufferedRelaxedTV1Unique),
		sfOpInsertBatch, 0x01, 0x00, 0x01, 0x02, // batchLen=2: k-000(c-01), k-001(c-02)
		sfOpInsertBatch, 0x15, 0x02, // batchLen=1 (21%3==0): k-002(c-01) -> ErrUniqueIndexConflict with k-000
		sfOpDeleteDocument, 0x00, 0x00, // delete k-000, freeing c-01
		sfOpInsertBatch, 0x15, 0x02, // batchLen=1: k-002(c-01) now succeeds
		sfOpUpdate, 0x02, 0x03, // update k-002 to c-03
		sfOpFlush, 0x01, 0x00,
		sfOpLookupIndexes, 0x00, 0x00,
		sfOpReopen, 0x00, 0x00,
	})

	// Seed 3: Column-shredded typed storage (strict) + multiple insert batches + pinned readView + ColumnStoreCompact + PlanColumnAssetReachability + ColumnAssetGC + reopen.
	f.Add([]byte{
		byte(storagefuzzModeColumnShreddedAssets),
		sfOpInsertBatch, 0x02, 0x00, 0x01, 0x01, 0x02, 0x02,
		sfOpInsertBatch, 0x02, 0x03, 0x04, 0x04, 0x05, 0x05,
		sfOpInsertBatch, 0x01, 0x06, 0x07, 0x07,
		sfOpCompactAndGC, 0x01, 0x00, // pinned read view + compact + GC
		sfOpUpdate, 0x01, 0x08,
		sfOpDeleteDocument, 0x00, 0x00,
		sfOpDeleteBatch, 0x01, 0x02, 0x03,
		sfOpCompactAndGC, 0x00, 0x00, // unpinned compact + GC
		sfOpReopen, 0x00, 0x00,
	})

	// Seed 4: Column-shredded typed storage (durable) + FindAndModify + compact + GC + reopen.
	f.Add([]byte{
		byte(storagefuzzModeColumnShreddedAssets),
		sfOpInsertBatch, 0x02, 0x00, 0x01, 0x01, 0x02, 0x02,
		sfOpInsertBatch, 0x02, 0x03, 0x04, 0x04, 0x05, 0x05,
		sfOpFindAndModifyMutate, 0x01, 0x02,
		sfOpFindAndModifyRemove, 0x00, 0x00,
		sfOpCompactAndGC, 0x00, 0x00,
		sfOpFlush, 0x01, 0x00,
		sfOpReopen, 0x00, 0x00,
	})

	// Seed 5: Buffered relaxed TemplateV1 rapid delete/reinsert/flush churn.
	f.Add([]byte{
		byte(storagefuzzModeBufferedRelaxedTV1Indexes),
		sfOpInsertBatch, 0x02, 0x04, 0x05, 0x05, 0x06, 0x06,
		sfOpDeleteBatch, 0x02, 0x04, 0x05, 0x06,
		sfOpInsertBatch, 0x10, 0x04, 0x05, 0x15, // batchLen=2 (0x10%3==1): k-004, k-005
		sfOpFindAndModifyMutate, 0x03, 0x01,
		sfOpFlush, 0x01, 0x00,
		sfOpDeleteDocument, 0x04, 0x00,
		sfOpReopen, 0x00, 0x00,
	})

	f.Fuzz(func(t *testing.T, data []byte) {
		runStoragefuzzCollectionsProgram(t, data)
	})
}
