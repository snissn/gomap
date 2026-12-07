package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
)

type storagefuzzEncDoc struct {
	TimeUS int64  `json:"time_us"`
	Tag    string `json:"tag"`
	Note   string `json:"note"`
}

func (d storagefuzzEncDoc) canonicalJSON() []byte {
	b, err := json.Marshal(d)
	if err != nil {
		panic(fmt.Sprintf("marshal storagefuzzEncDoc: %v", err))
	}
	return b
}

func mustParseStoragefuzzEncDoc(t *testing.T, raw []byte) storagefuzzEncDoc {
	t.Helper()
	var doc storagefuzzEncDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal storagefuzzEncDoc %q: %v", string(raw), err)
	}
	return doc
}

func newStoragefuzzEncKeyRing(t *testing.T, keyID uint32, seed byte) *crypto.StaticKeyRing {
	t.Helper()
	key := make([]byte, crypto.AES256KeySize)
	for i := range key {
		key[i] = seed ^ byte(i*13+5)
	}
	ring, err := crypto.NewSingleKeyRing(keyID, key)
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	return ring
}

func verifyStoragefuzzEncCollectionParity(
	t *testing.T,
	col *Collection,
	model *storagefuzz.Model,
	docs map[string]storagefuzzEncDoc,
	keySpace []string,
	label string,
) {
	t.Helper()
	gotMap := make(map[string][]byte, len(docs))
	wantTagCounts := make(map[string]int)
	for _, id := range keySpace {
		raw, found, err := col.GetInto([]byte(id), nil)
		if err != nil {
			t.Fatalf("%s: GetInto(%s): %v", label, id, err)
		}
		if !found {
			continue
		}
		parsed := mustParseStoragefuzzEncDoc(t, raw)
		gotMap[id] = parsed.canonicalJSON()
		wantTagCounts[parsed.Tag]++
	}
	if err := model.EqualMap(gotMap); err != nil {
		t.Fatalf("%s: primary document parity mismatch: %v", label, err)
	}
	if len(gotMap) != len(docs) {
		t.Fatalf("%s: doc count=%d want %d", label, len(gotMap), len(docs))
	}

	if len(docs) == 0 {
		return
	}
	dictRes, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "tag",
	})
	if err != nil {
		t.Fatalf("%s: RunColumnPhysicalQuery(GroupCount): %v", label, err)
	}
	gotTagCounts := make(map[string]int, len(dictRes.Groups))
	for _, g := range dictRes.Groups {
		gotTagCounts[g.Key] = g.Count
	}
	if len(gotTagCounts) != len(wantTagCounts) {
		t.Fatalf("%s: GroupCount groups=%v want %v", label, gotTagCounts, wantTagCounts)
	}
	for tag, wantN := range wantTagCounts {
		if gotTagCounts[tag] != wantN {
			t.Fatalf("%s: GroupCount[%q]=%d want %d (all=%v)", label, tag, gotTagCounts[tag], wantN, gotTagCounts)
		}
	}

	hourRes, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryHourCount,
		ValueColumn: "time_us",
	})
	if err != nil {
		t.Fatalf("%s: RunColumnPhysicalQuery(HourCount): %v", label, err)
	}
	var totalRows int
	for _, g := range hourRes.Groups {
		totalRows += g.Count
	}
	if totalRows != len(docs) {
		t.Fatalf("%s: HourCount totalRows=%d want %d", label, totalRows, len(docs))
	}
}

func assertEncryptedTCANonPlaintextWitness(t *testing.T, rootDir string, needles [][]byte) int {
	t.Helper()
	tcaPaths := listStoragefuzzTCASegments(t, rootDir)
	if len(tcaPaths) == 0 {
		t.Fatalf("expected at least one .tca file under %s", rootDir)
	}
	var sawEncryptedHeader int
	for path := range tcaPaths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", path, err)
		}
		if len(raw) == 0 {
			continue
		}
		if bytes.Contains(raw, append(columnAssetEncryptedMagic[:], columnAssetEncryptedVersion)) {
			sawEncryptedHeader++
		}
		for _, needle := range needles {
			if bytes.Contains(raw, needle) {
				t.Fatalf("plaintext sentinel %q leaked verbatim in .tca segment %s", needle, path)
			}
		}
	}
	if sawEncryptedHeader == 0 {
		t.Fatalf("expected at least one .tca segment under %s to carry TCAE encrypted envelope", rootDir)
	}
	return len(tcaPaths)
}

func runStoragefuzzCollectionsEncryption(t *testing.T, seed int64, rounds int, batchSize int) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	ringValid := newStoragefuzzEncKeyRing(t, 11, byte(0x31+(seed&0x3f)))
	ringWrong := newStoragefuzzEncKeyRing(t, 11, byte(0xA7^(seed&0x3f)))
	exactDeleteSupported := rootpublication.StableRelativeNamespaceSupported()
	const colName = "enc_typed_events"

	openEncrypted := func(targetDir string, ring crypto.KeyRing) (*backenddb.DB, *CollectionManager, error) {
		db, err := backenddb.Open(backenddb.Options{
			Dir:                    targetDir,
			CommandWAL:             true,
			Durability:             backenddb.DurabilityDurable,
			EncryptionKeyRing:      ring,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			return nil, nil, err
		}
		return db, NewCollectionManager(db), nil
	}

	db, mgr, err := openEncrypted(dir, ringValid)
	if err != nil {
		t.Fatalf("openEncrypted(initial): %v", err)
	}
	t.Cleanup(func() {
		if mgr != nil {
			_ = mgr.Close()
		}
		if db != nil {
			_ = db.Close()
		}
	})

	compatCfg := testTypedStorageCompatibilityConfig(ColumnRetainedPayloadFull)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: colName,
		Options: CollectionOptions{
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns:           compatCfg.Columns,
				AggregateMetadata: compatCfg.AggregateMetadata,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	secretTags := []string{
		"enc-tca-classified-alpha-8f2a",
		"enc-tca-classified-bravo-3c9e",
		"enc-tca-classified-charlie-6d1b",
	}
	const secretNotePrefix = "enc-tca-secret-note-payload-"
	const baseTimeUS = int64(1_700_000_000_000_000)

	rng := rand.New(rand.NewSource(seed))
	model := storagefuzz.NewModel()
	docs := make(map[string]storagefuzzEncDoc)
	keySpace := make([]string, 0, rounds*batchSize)
	keySeen := make(map[string]struct{})
	addKey := func(id string) {
		if _, ok := keySeen[id]; !ok {
			keySeen[id] = struct{}{}
			keySpace = append(keySpace, id)
		}
	}

	var allSuperseded []ColumnAssetRef

	for r := 0; r < rounds; r++ {
		// 1. InsertBatch creating a new encrypted .tca part.
		ids := make([][]byte, batchSize)
		payloads := make([][]byte, batchSize)
		for i := 0; i < batchSize; i++ {
			id := fmt.Sprintf("ev_%02d_%03d", r, i)
			addKey(id)
			doc := storagefuzzEncDoc{
				TimeUS: baseTimeUS + int64(r*batchSize+i)*3_600_000_000,
				Tag:    secretTags[(r+i+rng.Intn(len(secretTags)))%len(secretTags)],
				Note:   fmt.Sprintf("%s%02d-%03d", secretNotePrefix, r, i),
			}
			raw := doc.canonicalJSON()
			ids[i] = []byte(id)
			payloads[i] = raw
			docs[id] = doc
			model.Set([]byte(id), raw)
		}
		if _, err := col.InsertBatch(ids, payloads); err != nil {
			t.Fatalf("round %d InsertBatch: %v", r, err)
		}

		// 2. Update a few existing documents.
		for u := 0; u < 3 && len(keySpace) > 0; u++ {
			id := keySpace[rng.Intn(len(keySpace))]
			if _, ok := docs[id]; !ok {
				continue
			}
			updated := storagefuzzEncDoc{
				TimeUS: baseTimeUS + int64(1000+r*32+u)*3_600_000_000,
				Tag:    secretTags[(r+u+1)%len(secretTags)],
				Note:   fmt.Sprintf("%supdated-%02d-%02d", secretNotePrefix, r, u),
			}
			raw := updated.canonicalJSON()
			found, changed, err := col.Update([]byte(id), func(_ []byte) ([]byte, bool, error) {
				return raw, true, nil
			})
			if err != nil {
				t.Fatalf("round %d Update(%s): %v", r, id, err)
			}
			if !found || !changed {
				t.Fatalf("round %d Update(%s): found=%v changed=%v want true, true", r, id, found, changed)
			}
			docs[id] = updated
			model.Set([]byte(id), raw)
		}

		// 3. Delete one existing document (keeping collection non-empty).
		if len(docs) > 4 {
			for _, id := range keySpace {
				if _, ok := docs[id]; ok {
					deleted, err := col.DeleteDocument([]byte(id))
					if err != nil {
						t.Fatalf("round %d DeleteDocument(%s): %v", r, id, err)
					}
					if !deleted {
						t.Fatalf("round %d DeleteDocument(%s): deleted=false want true", r, id)
					}
					delete(docs, id)
					model.Delete([]byte(id))
					break
				}
			}
		}

		if err := db.Checkpoint(); err != nil {
			t.Fatalf("round %d Checkpoint: %v", r, err)
		}

		verifyStoragefuzzEncCollectionParity(t, col, model, docs, keySpace, fmt.Sprintf("round%d_post_writes", r))

		// 4. Compact storage, advance durable fallback, plan reachability, and run ColumnAssetGC.
		// Record pre-compact manifest asset refs so superseded .tca segments that
		// remain on disk (e.g., Windows dry-run GC where in-place unlink is skipped)
		// are accounted for in PlanColumnAssetReachability CandidateRefs.
		preCompactRefs := columnManifestAssetRefsForCollectionM12A(t, db, col)
		if _, err := col.CompactStorage(ctx, CompactStorageOptions{}); err != nil {
			t.Fatalf("round %d CompactStorage: %v", r, err)
		}
		allSuperseded = append(allSuperseded, preCompactRefs...)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("round %d post-compact Checkpoint: %v", r, err)
		}
		if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			t.Fatalf("round %d AdvanceColumnAssetDurableFallback: %v", r, err)
		}

		activeCandidates := filterExistingTCACandidateRefs(db.ColumnAssetRootDir(), allSuperseded)
		plan, err := col.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{
			Detailed:      true,
			CandidateRefs: activeCandidates,
		})
		if err != nil {
			t.Fatalf("round %d PlanColumnAssetReachability: %v", r, err)
		}
		if !plan.Complete || plan.Segments.Unknown != 0 || plan.Segments.Missing != 0 {
			t.Fatalf("round %d reachability plan not clean: %+v", r, plan.Segments)
		}

		beforeTCA := listStoragefuzzTCASegments(t, db.ColumnAssetRootDir())
		gcStats, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			DryRun:                   !exactDeleteSupported,
			TruncateUnpublishedTails: false,
			Detailed:                 true,
			CandidateRefs:            activeCandidates,
		})
		if err != nil {
			t.Fatalf("round %d ColumnAssetGC: %v", r, err)
		}
		if !gcStats.Plan.Complete || gcStats.Plan.Segments.Unknown != 0 || gcStats.Plan.Segments.Missing != 0 {
			t.Fatalf("round %d ColumnAssetGC plan not clean: %+v", r, gcStats.Plan.Segments)
		}
		verifyStoragefuzzColumnAssetGCFiles(t, db.ColumnAssetRootDir(), beforeTCA, gcStats.Plan, gcStats, exactDeleteSupported, fmt.Sprintf("round%d_gc", r))

		verifyStoragefuzzEncCollectionParity(t, col, model, docs, keySpace, fmt.Sprintf("round%d_post_gc", r))
	}

	// Create an unreachable encrypted .tca asset (and rewrite if it shares a mixed
	// segment with live refs) so PlanColumnAssetReachability + ColumnAssetGC
	// always exercise positive reclamation work (real deletion on Unix, exact
	// eligibility dry-run on Windows).
	beforeRewriteRefs := columnManifestAssetRefsForCollectionM12A(t, db, col)
	if len(beforeRewriteRefs) == 0 {
		t.Fatalf("expected non-empty manifest .tca asset refs before GC witness")
	}
	effectiveCfg := *compatCfg
	effectiveCfg.AssetManager = &ColumnAssetManagerConfig{
		Kind:              ColumnAssetManagerValueLogShaped,
		IsolatedNamespace: true,
		Namespace:         beforeRewriteRefs[0].Namespace,
	}
	deadCandidate, err := writeColumnPhysicalAssetToManager(db.ColumnAssetRootDir(), effectiveCfg, []byte("enc-tca-dead-candidate-for-gc"), 99, 999)
	if err != nil {
		t.Fatalf("writeColumnPhysicalAssetToManager(deadCandidate): %v", err)
	}
	deadSharesLiveSegment := false
	for _, ref := range beforeRewriteRefs {
		if ref.FileID == deadCandidate.FileID {
			deadSharesLiveSegment = true
			break
		}
	}
	if deadSharesLiveSegment {
		rewriteStats, err := col.ColumnAssetRewrite(ctx, ColumnAssetRewriteOptions{
			CandidateRefs: []ColumnAssetRef{deadCandidate},
		})
		if err != nil {
			t.Fatalf("ColumnAssetRewrite(encrypted): %v", err)
		}
		if rewriteStats.RefsRemapped == 0 {
			t.Fatalf("expected ColumnAssetRewrite to remap >=1 encrypted ref on mixed segment, got %+v", rewriteStats)
		}
		allSuperseded = append(allSuperseded, beforeRewriteRefs...)
	}
	allSuperseded = append(allSuperseded, deadCandidate)

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("post-rewrite Checkpoint: %v", err)
	}
	if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
		t.Fatalf("post-rewrite AdvanceColumnAssetDurableFallback: %v", err)
	}

	finalCandidates := filterExistingTCACandidateRefs(db.ColumnAssetRootDir(), allSuperseded)
	gcPlan, err := col.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{
		Detailed:      true,
		CandidateRefs: finalCandidates,
	})
	if err != nil {
		t.Fatalf("post-rewrite PlanColumnAssetReachability: %v", err)
	}
	if !gcPlan.Complete || gcPlan.Segments.Unknown != 0 || gcPlan.Segments.Missing != 0 {
		t.Fatalf("post-rewrite reachability plan not clean: %+v", gcPlan.Segments)
	}
	if gcPlan.Segments.Reclaimable == 0 {
		t.Fatalf("expected >=1 reclaimable superseded encrypted .tca segment after rewrite, got %+v", gcPlan.Segments)
	}

	beforeFinalTCA := listStoragefuzzTCASegments(t, db.ColumnAssetRootDir())
	finalGC, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
		DryRun:                   !exactDeleteSupported,
		TruncateUnpublishedTails: false,
		Detailed:                 true,
		CandidateRefs:            finalCandidates,
	})
	if err != nil {
		t.Fatalf("post-rewrite ColumnAssetGC: %v", err)
	}
	if !finalGC.Plan.Complete || finalGC.Plan.Segments.Unknown != 0 || finalGC.Plan.Segments.Missing != 0 {
		t.Fatalf("post-rewrite ColumnAssetGC plan not clean: %+v", finalGC.Plan.Segments)
	}
	if exactDeleteSupported {
		if finalGC.SegmentsDeleted == 0 || finalGC.SegmentsDeleted != gcPlan.Segments.Reclaimable {
			t.Fatalf("expected Unix ColumnAssetGC to delete %d reclaimable .tca segments, got %+v", gcPlan.Segments.Reclaimable, finalGC)
		}
	} else {
		if finalGC.SegmentsEligible != gcPlan.Segments.Reclaimable || finalGC.SegmentsDeleted != 0 {
			t.Fatalf("expected Windows dry-run ColumnAssetGC SegmentsEligible=%d SegmentsDeleted=0, got %+v", gcPlan.Segments.Reclaimable, finalGC)
		}
	}
	verifyStoragefuzzColumnAssetGCFiles(t, db.ColumnAssetRootDir(), beforeFinalTCA, gcPlan, finalGC, exactDeleteSupported, "post_rewrite_gc")
	verifyStoragefuzzEncCollectionParity(t, col, model, docs, keySpace, "post_rewrite_gc")

	// Capture live refs before closing so we know an exact live .tca file for tamper testing.
	liveRefs := columnManifestAssetRefsForCollectionM12A(t, db, col)
	if len(liveRefs) == 0 {
		t.Fatalf("expected non-empty live manifest .tca asset refs")
	}
	assetRootRel, err := filepath.Rel(dir, db.ColumnAssetRootDir())
	if err != nil {
		t.Fatalf("Rel(assetRoot): %v", err)
	}

	// Non-plaintext witness on all .tca files on disk.
	needles := make([][]byte, 0, len(secretTags)+1)
	for _, tag := range secretTags {
		needles = append(needles, []byte(tag))
	}
	needles = append(needles, []byte(secretNotePrefix))
	assertEncryptedTCANonPlaintextWitness(t, db.ColumnAssetRootDir(), needles)

	// Clean close + reopen parity check.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	mgr = nil
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	db = nil

	reopenDB, reopenMgr, err := openEncrypted(dir, ringValid)
	if err != nil {
		t.Fatalf("openEncrypted(reopen): %v", err)
	}
	t.Cleanup(func() {
		if reopenMgr != nil {
			_ = reopenMgr.Close()
		}
		if reopenDB != nil {
			_ = reopenDB.Close()
		}
	})
	reopenCol, err := reopenMgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	verifyStoragefuzzEncCollectionParity(t, reopenCol, model, docs, keySpace, "clean_reopen")
	reopenPlan, err := reopenCol.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{Detailed: true})
	if err != nil {
		t.Fatalf("reopen PlanColumnAssetReachability: %v", err)
	}
	if !reopenPlan.Complete || reopenPlan.Segments.Unknown != 0 || reopenPlan.Segments.Missing != 0 {
		t.Fatalf("reopen reachability plan not clean: %+v", reopenPlan.Segments)
	}
	if err := reopenMgr.Close(); err != nil {
		t.Fatalf("reopenMgr.Close: %v", err)
	}
	reopenMgr = nil
	if err := reopenDB.Close(); err != nil {
		t.Fatalf("reopenDB.Close: %v", err)
	}
	reopenDB = nil

	// Fail-closed negative controls directly on dir (preserving stable resource
	// physical identity after the intact clean_reopen positive control above).
	// 1) Missing key fails closed on column asset read/query.
	t.Run("missing_key_fail_closed", func(t *testing.T) {
		cDB, err := backenddb.Open(backenddb.Options{
			Dir:                    dir,
			CommandWAL:             true,
			ReadOnly:               true,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			if !errors.Is(err, crypto.ErrMissingKeyRing) {
				t.Fatalf("open(no key) err=%v want ErrMissingKeyRing", err)
			}
			return
		}
		cMgr := NewCollectionManager(cDB)
		t.Cleanup(func() {
			if cMgr != nil {
				_ = cMgr.Close()
			}
			if cDB != nil {
				_ = cDB.Close()
			}
		})
		cCol, colErr := cMgr.OpenCollection(colName)
		if colErr != nil {
			if !errors.Is(colErr, crypto.ErrMissingKeyRing) {
				t.Fatalf("OpenCollection(no key) err=%v want ErrMissingKeyRing", colErr)
			}
			return
		}
		_, qErr := cCol.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupCount,
			GroupColumn: "tag",
		})
		if !errors.Is(qErr, crypto.ErrMissingKeyRing) {
			t.Fatalf("RunColumnPhysicalQuery(no key) err=%v want ErrMissingKeyRing", qErr)
		}
		_ = cMgr.Close()
		cMgr = nil
		_ = cDB.Close()
		cDB = nil
	})

	// 2) Wrong key fails closed on column asset read/query.
	t.Run("wrong_key_fail_closed", func(t *testing.T) {
		cDB, err := backenddb.Open(backenddb.Options{
			Dir:                    dir,
			CommandWAL:             true,
			ReadOnly:               true,
			EncryptionKeyRing:      ringWrong,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			if !errors.Is(err, crypto.ErrAuthFailed) {
				t.Fatalf("open(wrong key) err=%v want ErrAuthFailed", err)
			}
			return
		}
		cMgr := NewCollectionManager(cDB)
		t.Cleanup(func() {
			if cMgr != nil {
				_ = cMgr.Close()
			}
			if cDB != nil {
				_ = cDB.Close()
			}
		})
		cCol, colErr := cMgr.OpenCollection(colName)
		if colErr != nil {
			if !errors.Is(colErr, crypto.ErrAuthFailed) {
				t.Fatalf("OpenCollection(wrong key) err=%v want ErrAuthFailed", colErr)
			}
			return
		}
		_, qErr := cCol.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupCount,
			GroupColumn: "tag",
		})
		if !errors.Is(qErr, crypto.ErrAuthFailed) {
			t.Fatalf("RunColumnPhysicalQuery(wrong key) err=%v want ErrAuthFailed", qErr)
		}
		_ = cMgr.Close()
		cMgr = nil
		_ = cDB.Close()
		cDB = nil
	})

	// 3) Occupied .tca encrypted payload byte-flip directly on dir fails closed.
	t.Run("tca_payload_tamper_fail_closed", func(t *testing.T) {
		tamperAssetRoot := filepath.Join(dir, assetRootRel)

		var tamperedPath string
		var tamperedRef ColumnAssetRef
		var tamperedSlice []byte
		for _, ref := range liveRefs {
			segPath, pathErr := columnAssetSegmentPath(tamperAssetRoot, ref)
			if pathErr != nil {
				continue
			}
			raw, readErr := os.ReadFile(segPath)
			if readErr != nil {
				continue
			}
			if ref.Offset < 0 || ref.Offset+ref.Length > int64(len(raw)) {
				continue
			}
			slice := raw[ref.Offset : ref.Offset+ref.Length]
			if !hasColumnAssetEncryptedEnvelope(slice) {
				continue
			}
			// Flip a byte strictly inside the occupied encrypted payload/tag
			// (past the 5-byte TCAE\x01 header and 16-byte keyID+nonce).
			flipRel := columnAssetEncryptedHeaderLen + 16 + (len(slice)-columnAssetEncryptedHeaderLen-16)/2
			raw[ref.Offset+int64(flipRel)] ^= 0x5A
			if err := os.WriteFile(segPath, raw, 0o644); err != nil {
				t.Fatalf("WriteFile(%s): %v", segPath, err)
			}
			tamperedPath = segPath
			tamperedRef = ref
			tamperedSlice = append([]byte(nil), raw[ref.Offset:ref.Offset+ref.Length]...)
			break
		}
		if tamperedPath == "" {
			t.Fatalf("could not locate live encrypted .tca block to tamper under %s", tamperAssetRoot)
		}

		// Direct AEAD check on the tampered .tca block must fail with ErrAuthFailed.
		fc, fcErr := crypto.NewFrameCipher(ringValid)
		if fcErr != nil {
			t.Fatalf("NewFrameCipher: %v", fcErr)
		}
		if _, decErr := OpenColumnAssetBlock(fc, tamperedRef.FileID, tamperedRef.Offset, tamperedSlice); !errors.Is(decErr, crypto.ErrAuthFailed) {
			t.Fatalf("OpenColumnAssetBlock(tampered .tca %s) err=%v want ErrAuthFailed", tamperedPath, decErr)
		}

		tDB, tMgr, openErr := openEncrypted(dir, ringValid)
		if openErr != nil {
			if !errors.Is(openErr, crypto.ErrAuthFailed) && !strings.Contains(openErr.Error(), "column logical obligation checksum mismatch") {
				t.Fatalf("open(tampered .tca %s) err=%v want ErrAuthFailed or column logical obligation checksum mismatch", tamperedPath, openErr)
			}
			return
		}
		t.Cleanup(func() {
			if tMgr != nil {
				_ = tMgr.Close()
			}
			if tDB != nil {
				_ = tDB.Close()
			}
		})
		tCol, colErr := tMgr.OpenCollection(colName)
		if colErr != nil {
			if !errors.Is(colErr, crypto.ErrAuthFailed) {
				t.Fatalf("OpenCollection(tampered .tca %s) err=%v want ErrAuthFailed", tamperedPath, colErr)
			}
			return
		}
		_, qErr1 := tCol.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupCount,
			GroupColumn: "tag",
		})
		_, qErr2 := tCol.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryHourCount,
			ValueColumn: "time_us",
		})
		_ = tMgr.Close()
		tMgr = nil
		_ = tDB.Close()
		tDB = nil
		if !errors.Is(qErr1, crypto.ErrAuthFailed) && !errors.Is(qErr2, crypto.ErrAuthFailed) {
			t.Fatalf("tampered .tca segment %s: expected ErrAuthFailed on column query, got qErr1=%v qErr2=%v", tamperedPath, qErr1, qErr2)
		}
	})
}

func filterExistingTCACandidateRefs(assetRoot string, refs []ColumnAssetRef) []ColumnAssetRef {
	if len(refs) == 0 {
		return nil
	}
	out := make([]ColumnAssetRef, 0, len(refs))
	seen := make(map[ColumnAssetRef]struct{}, len(refs))
	for _, ref := range refs {
		if _, dup := seen[ref]; dup {
			continue
		}
		segPath, err := columnAssetSegmentPath(assetRoot, ref)
		if err != nil {
			continue
		}
		info, err := os.Stat(segPath)
		if err != nil || info.IsDir() || ref.Offset < 0 || ref.Offset+ref.Length > info.Size() {
			continue
		}
		seen[ref] = struct{}{}
		out = append(out, ref)
	}
	return out
}

func TestStorageCollectionsEncryptionSmoke(t *testing.T) {
	runStoragefuzzCollectionsEncryption(t, 64396001, 3, 12)
}

func TestStorageCollectionsEncryptionStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run encrypted collections stress suite")
	}
	for idx, seed := range []int64{64397001, 64397002} {
		seed := seed
		t.Run(fmt.Sprintf("seed_%d", idx), func(t *testing.T) {
			runStoragefuzzCollectionsEncryption(t, seed, 6, 20)
		})
	}
}
