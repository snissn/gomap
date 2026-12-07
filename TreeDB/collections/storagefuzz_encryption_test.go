package collections

import (
	"bytes"
	"context"
	"crypto/cipher"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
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

// rotatableCollectionKeyRing is a lock-free thread-safe crypto.KeyRing wrapper
// supporting live in-place active key rotation without closing the DB handle.
type rotatableCollectionKeyRing struct {
	cur atomic.Pointer[crypto.StaticKeyRing]
}

func newRotatableCollectionKeyRing(initial *crypto.StaticKeyRing) *rotatableCollectionKeyRing {
	r := &rotatableCollectionKeyRing{}
	r.cur.Store(initial)
	return r
}

func (r *rotatableCollectionKeyRing) Rotate(next *crypto.StaticKeyRing) {
	r.cur.Store(next)
}

func (r *rotatableCollectionKeyRing) ActiveKey() (uint32, cipher.AEAD) {
	cur := r.cur.Load()
	if cur == nil {
		return 0, nil
	}
	return cur.ActiveKey()
}

func (r *rotatableCollectionKeyRing) KeyByID(keyID uint32) (cipher.AEAD, error) {
	cur := r.cur.Load()
	if cur == nil {
		return nil, crypto.ErrMissingKeyRing
	}
	return cur.KeyByID(keyID)
}

func makeStoragefuzzRawAES256Key(seed byte) []byte {
	key := make([]byte, crypto.AES256KeySize)
	for i := range key {
		key[i] = seed ^ byte(i*29+7)
	}
	return key
}

func classifyTCARefsByCipher(
	t *testing.T,
	assetRoot string,
	refs []ColumnAssetRef,
	fcV1 *crypto.FrameCipher,
	fcV2 *crypto.FrameCipher,
) (v1Count, v2Count int) {
	t.Helper()
	for _, ref := range refs {
		segPath, err := columnAssetSegmentPath(assetRoot, ref)
		if err != nil {
			t.Fatalf("columnAssetSegmentPath(%+v): %v", ref, err)
		}
		f, err := os.Open(segPath)
		if err != nil {
			t.Fatalf("Open(%s): %v", segPath, err)
		}
		info, statErr := f.Stat()
		if statErr != nil {
			_ = f.Close()
			t.Fatalf("Stat(%s): %v", segPath, statErr)
		}
		if ref.Offset < 0 || ref.Length <= 0 || ref.Length > info.Size() || ref.Offset > info.Size()-ref.Length {
			_ = f.Close()
			t.Fatalf("ref %+v out of bounds for %s (size=%d)", ref, segPath, info.Size())
		}
		block := make([]byte, ref.Length)
		n, readErr := f.ReadAt(block, ref.Offset)
		_ = f.Close()
		if readErr != nil || int64(n) != ref.Length {
			t.Fatalf("ReadAt(%s, off=%d, len=%d): n=%d err=%v", segPath, ref.Offset, ref.Length, n, readErr)
		}
		if !hasColumnAssetEncryptedEnvelope(block) {
			t.Fatalf("ref %+v in %s missing TCAE encrypted envelope", ref, segPath)
		}
		if _, errNil := OpenColumnAssetBlock(nil, ref.FileID, ref.Offset, block); !errors.Is(errNil, crypto.ErrMissingKeyRing) {
			t.Fatalf("OpenColumnAssetBlock(nil, ref=%+v) err=%v want ErrMissingKeyRing", ref, errNil)
		}
		_, errV1 := OpenColumnAssetBlock(fcV1, ref.FileID, ref.Offset, block)
		_, errV2 := OpenColumnAssetBlock(fcV2, ref.FileID, ref.Offset, block)
		switch {
		case errV1 == nil && errors.Is(errV2, crypto.ErrKeyNotFound):
			v1Count++
		case errV2 == nil && errors.Is(errV1, crypto.ErrKeyNotFound):
			v2Count++
		default:
			t.Fatalf("unexpected cipher classification for ref %+v: errV1=%v errV2=%v", ref, errV1, errV2)
		}
	}
	return v1Count, v2Count
}

func runStoragefuzzCollectionsEncryptionKeyRotation(t *testing.T, seed int64, v1Rounds, v2Rounds, batchSize int) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()

	const (
		keyIDV1 = uint32(11)
		keyIDV2 = uint32(12)
		colName = "enc_tca_rot_events"
	)
	k1 := makeStoragefuzzRawAES256Key(byte(0x21 + (seed & 0x3f)))
	k2 := makeStoragefuzzRawAES256Key(byte(0x81 + (seed & 0x3f)))

	ringV1, err := crypto.NewSingleKeyRing(keyIDV1, k1)
	if err != nil {
		t.Fatalf("NewSingleKeyRing(v1): %v", err)
	}
	ringV12, err := crypto.NewStaticKeyRing(keyIDV2, map[uint32][]byte{
		keyIDV1: k1,
		keyIDV2: k2,
	})
	if err != nil {
		t.Fatalf("NewStaticKeyRing(v12): %v", err)
	}
	ringV2, err := crypto.NewSingleKeyRing(keyIDV2, k2)
	if err != nil {
		t.Fatalf("NewSingleKeyRing(v2): %v", err)
	}
	fcV1, err := crypto.NewFrameCipher(ringV1)
	if err != nil {
		t.Fatalf("NewFrameCipher(v1): %v", err)
	}
	fcV2, err := crypto.NewFrameCipher(ringV2)
	if err != nil {
		t.Fatalf("NewFrameCipher(v2): %v", err)
	}

	exactDeleteSupported := rootpublication.StableRelativeNamespaceSupported()

	openEncrypted := func(targetDir string, ring crypto.KeyRing, readOnly bool) (*backenddb.DB, *CollectionManager, error) {
		db, openErr := backenddb.Open(backenddb.Options{
			Dir:                    targetDir,
			CommandWAL:             true,
			Durability:             backenddb.DurabilityDurable,
			ReadOnly:               readOnly,
			EncryptionKeyRing:      ring,
			DisableBackgroundPrune: true,
		})
		if openErr != nil {
			return nil, nil, openErr
		}
		return db, NewCollectionManager(db), nil
	}

	liveRing := newRotatableCollectionKeyRing(ringV1)
	db, mgr, err := openEncrypted(dir, liveRing, false)
	if err != nil {
		t.Fatalf("openEncrypted(v1): %v", err)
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
		"rot-tca-classified-delta-4e7a",
		"rot-tca-classified-echo-9b1c",
		"rot-tca-classified-foxtrot-2f8d",
	}
	const secretNotePrefix = "rot-tca-secret-note-payload-"
	const baseTimeUS = int64(1_710_000_000_000_000)

	rng := rand.New(rand.NewSource(seed))
	model := storagefuzz.NewModel()
	docs := make(map[string]storagefuzzEncDoc)
	keySpace := make([]string, 0, (v1Rounds+v2Rounds+1)*batchSize)
	keySeen := make(map[string]struct{})
	addKey := func(id string) {
		if _, ok := keySeen[id]; !ok {
			keySeen[id] = struct{}{}
			keySpace = append(keySpace, id)
		}
	}

	applyRoundMutations := func(targetCol *Collection, targetDB *backenddb.DB, phase string, roundIdx int) {
		t.Helper()
		ids := make([][]byte, batchSize)
		payloads := make([][]byte, batchSize)
		for i := 0; i < batchSize; i++ {
			id := fmt.Sprintf("%s_%02d_%03d", phase, roundIdx, i)
			addKey(id)
			doc := storagefuzzEncDoc{
				TimeUS: baseTimeUS + int64(roundIdx*batchSize+i)*3_600_000_000,
				Tag:    secretTags[(roundIdx+i+rng.Intn(len(secretTags)))%len(secretTags)],
				Note:   fmt.Sprintf("%s%s-%02d-%03d", secretNotePrefix, phase, roundIdx, i),
			}
			raw := doc.canonicalJSON()
			ids[i] = []byte(id)
			payloads[i] = raw
			docs[id] = doc
			model.Set([]byte(id), raw)
		}
		if _, err := targetCol.InsertBatch(ids, payloads); err != nil {
			t.Fatalf("%s round %d InsertBatch: %v", phase, roundIdx, err)
		}
		for u := 0; u < 2 && len(keySpace) > 0; u++ {
			id := keySpace[rng.Intn(len(keySpace))]
			if _, ok := docs[id]; !ok {
				continue
			}
			updated := storagefuzzEncDoc{
				TimeUS: baseTimeUS + int64(2000+roundIdx*32+u)*3_600_000_000,
				Tag:    secretTags[(roundIdx+u+1)%len(secretTags)],
				Note:   fmt.Sprintf("%s%s-upd-%02d-%02d", secretNotePrefix, phase, roundIdx, u),
			}
			raw := updated.canonicalJSON()
			found, changed, err := targetCol.Update([]byte(id), func(_ []byte) ([]byte, bool, error) {
				return raw, true, nil
			})
			if err != nil {
				t.Fatalf("%s round %d Update(%s): %v", phase, roundIdx, id, err)
			}
			if !found || !changed {
				t.Fatalf("%s round %d Update(%s): found=%v changed=%v want true, true", phase, roundIdx, id, found, changed)
			}
			docs[id] = updated
			model.Set([]byte(id), raw)
		}
		if len(docs) > 4 {
			for _, id := range keySpace {
				if _, ok := docs[id]; ok {
					deleted, err := targetCol.DeleteDocument([]byte(id))
					if err != nil {
						t.Fatalf("%s round %d DeleteDocument(%s): %v", phase, roundIdx, id, err)
					}
					if !deleted {
						t.Fatalf("%s round %d DeleteDocument(%s): deleted=false want true", phase, roundIdx, id)
					}
					delete(docs, id)
					model.Delete([]byte(id))
					break
				}
			}
		}
		if err := targetDB.Checkpoint(); err != nil {
			t.Fatalf("%s round %d Checkpoint: %v", phase, roundIdx, err)
		}
	}

	var allSuperseded []ColumnAssetRef

	// Phase 1: Write & compact encrypted .tca assets under active key v1.
	for r := 0; r < v1Rounds; r++ {
		applyRoundMutations(col, db, "v1", r)
		preCompactRefs := columnManifestAssetRefsForCollectionM12A(t, db, col)
		if _, err := col.CompactStorage(ctx, CompactStorageOptions{}); err != nil {
			t.Fatalf("v1 round %d CompactStorage: %v", r, err)
		}
		allSuperseded = append(allSuperseded, preCompactRefs...)
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("v1 round %d post-compact Checkpoint: %v", r, err)
		}
		if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			t.Fatalf("v1 round %d AdvanceColumnAssetDurableFallback: %v", r, err)
		}
		verifyStoragefuzzEncCollectionParity(t, col, model, docs, keySpace, fmt.Sprintf("v1_round%d", r))
	}

	// Clean up superseded pre-rotation segments before recording live v1 .tca files.
	v1Candidates := filterExistingTCACandidateRefs(db.ColumnAssetRootDir(), allSuperseded)
	if len(v1Candidates) > 0 {
		if _, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			DryRun:                   !exactDeleteSupported || runtime.GOOS == "windows",
			TruncateUnpublishedTails: false,
			Detailed:                 true,
			CandidateRefs:            v1Candidates,
		}); err != nil {
			t.Fatalf("v1 pre-rotation ColumnAssetGC: %v", err)
		}
	}

	preRotationLiveRefs := columnManifestAssetRefsForCollectionM12A(t, db, col)
	if len(preRotationLiveRefs) == 0 {
		t.Fatalf("expected non-empty live v1 manifest .tca refs before rotation")
	}
	v1OnlyCount, v2UnexpectedCount := classifyTCARefsByCipher(t, db.ColumnAssetRootDir(), preRotationLiveRefs, fcV1, fcV2)
	if v1OnlyCount != len(preRotationLiveRefs) || v2UnexpectedCount != 0 {
		t.Fatalf("pre-rotation refs cipher classification: v1=%d v2=%d want v1=%d v2=0", v1OnlyCount, v2UnexpectedCount, len(preRotationLiveRefs))
	}

	preRotationRefSet := make(map[ColumnAssetRef]struct{}, len(preRotationLiveRefs))
	for _, ref := range preRotationLiveRefs {
		preRotationRefSet[ref] = struct{}{}
	}
	preRotationTCAPaths := listStoragefuzzTCASegments(t, db.ColumnAssetRootDir())
	if len(preRotationTCAPaths) == 0 {
		t.Fatalf("expected >=1 pre-rotation v1 .tca file on disk")
	}

	// Phase 2: Live in-place rotation v1 -> {v1, v2} (active v2) without closing DB.
	liveRing.Rotate(ringV12)
	for r := 0; r < v2Rounds; r++ {
		applyRoundMutations(col, db, "v2", r)
	}
	verifyStoragefuzzEncCollectionParity(t, col, model, docs, keySpace, "live_mixed_v1_v2")

	// Prove live rotation produced mixed v1+v2 encrypted .tca segments in place
	// and that 100% of newly created post-rotation refs use v2 (no partial cutover).
	mixedLiveRefs := columnManifestAssetRefsForCollectionM12A(t, db, col)
	var survivingPreRotRefs, newPostRotRefs []ColumnAssetRef
	for _, ref := range mixedLiveRefs {
		if _, existed := preRotationRefSet[ref]; existed {
			survivingPreRotRefs = append(survivingPreRotRefs, ref)
		} else {
			newPostRotRefs = append(newPostRotRefs, ref)
		}
	}
	if len(survivingPreRotRefs) == 0 || len(newPostRotRefs) == 0 {
		t.Fatalf("expected both surviving pre-rotation and new post-rotation refs, got surviving=%d new=%d", len(survivingPreRotRefs), len(newPostRotRefs))
	}
	survV1, survV2 := classifyTCARefsByCipher(t, db.ColumnAssetRootDir(), survivingPreRotRefs, fcV1, fcV2)
	if survV1 != len(survivingPreRotRefs) || survV2 != 0 {
		t.Fatalf("surviving pre-rotation refs cipher classification: v1=%d v2=%d want v1=%d v2=0", survV1, survV2, len(survivingPreRotRefs))
	}
	newV1, newV2 := classifyTCARefsByCipher(t, db.ColumnAssetRootDir(), newPostRotRefs, fcV1, fcV2)
	if newV1 != 0 || newV2 != len(newPostRotRefs) {
		t.Fatalf("new post-rotation refs cipher classification: v1=%d v2=%d want v1=0 v2=%d", newV1, newV2, len(newPostRotRefs))
	}

	// Phase 3: Full .tca re-encryption via ColumnAssetRewrite(ForceRewriteAll: true)
	// followed by Checkpoint + AdvanceColumnAssetDurableFallback + ColumnAssetGC.
	activeCandidates := filterExistingTCACandidateRefs(db.ColumnAssetRootDir(), allSuperseded)
	dryRewrite, err := col.ColumnAssetRewrite(ctx, ColumnAssetRewriteOptions{
		DryRun:          true,
		ForceRewriteAll: true,
		Detailed:        true,
		CandidateRefs:   activeCandidates,
	})
	if err != nil {
		t.Fatalf("ColumnAssetRewrite(ForceRewriteAll, DryRun): %v", err)
	}
	if !dryRewrite.DryRun || dryRewrite.SegmentsEligible == 0 || dryRewrite.RefsEligible != len(mixedLiveRefs) ||
		dryRewrite.RefsSkipped != 0 || dryRewrite.SegmentsSkipped != 0 ||
		dryRewrite.BytesCopied <= 0 || dryRewrite.SegmentsRewritten != 0 || dryRewrite.RefsRemapped != 0 {
		t.Fatalf("unexpected ForceRewriteAll dry-run stats: %+v (want RefsEligible=%d)", dryRewrite, len(mixedLiveRefs))
	}

	rewriteStats, err := col.ColumnAssetRewrite(ctx, ColumnAssetRewriteOptions{
		ForceRewriteAll: true,
		Detailed:        true,
		CandidateRefs:   activeCandidates,
	})
	if err != nil {
		t.Fatalf("ColumnAssetRewrite(ForceRewriteAll): %v", err)
	}
	if rewriteStats.SegmentsRewritten == 0 || rewriteStats.RefsRemapped != len(mixedLiveRefs) ||
		rewriteStats.RefsSkipped != 0 || rewriteStats.SegmentsSkipped != 0 ||
		rewriteStats.BytesCopied != dryRewrite.BytesCopied ||
		len(rewriteStats.SupersededRefs) != len(mixedLiveRefs) || len(rewriteStats.RemappedRefs) != len(mixedLiveRefs) ||
		rewriteStats.RemapSegmentFileID == 0 {
		t.Fatalf("unexpected ForceRewriteAll stats: %+v (dryRun=%+v want RefsRemapped=%d)", rewriteStats, dryRewrite, len(mixedLiveRefs))
	}

	// Verify ColumnAssetRewrite never prematurely unlinks pre-rotation source
	// segments before durable fallback advances and ColumnAssetGC runs.
	for oldTCA := range preRotationTCAPaths {
		if _, statErr := os.Stat(oldTCA); statErr != nil {
			t.Fatalf("pre-rotation v1 .tca segment %s disappeared immediately after ColumnAssetRewrite before GC: %v", oldTCA, statErr)
		}
	}

	// Prove exact set equality between published live refs and RemappedRefs,
	// and that 100% of live manifest .tca refs are now encrypted under v2 only.
	postRewriteLiveRefs := columnManifestAssetRefsForCollectionM12A(t, db, col)
	if len(postRewriteLiveRefs) != len(rewriteStats.RemappedRefs) {
		t.Fatalf("post-rewrite live ref count=%d want %d (RemappedRefs)", len(postRewriteLiveRefs), len(rewriteStats.RemappedRefs))
	}
	remappedSet := make(map[ColumnAssetRef]struct{}, len(rewriteStats.RemappedRefs))
	for _, ref := range rewriteStats.RemappedRefs {
		remappedSet[ref] = struct{}{}
	}
	for _, ref := range postRewriteLiveRefs {
		if _, ok := remappedSet[ref]; !ok {
			t.Fatalf("post-rewrite live ref %+v not present in RemappedRefs", ref)
		}
	}
	postV1Count, postV2Count := classifyTCARefsByCipher(t, db.ColumnAssetRootDir(), postRewriteLiveRefs, fcV1, fcV2)
	if postV1Count != 0 || postV2Count != len(postRewriteLiveRefs) {
		t.Fatalf("post-rewrite live .tca refs cipher classification: v1=%d v2=%d want v1=0 v2=%d", postV1Count, postV2Count, len(postRewriteLiveRefs))
	}

	allSuperseded = append(allSuperseded, rewriteStats.SupersededRefs...)
	if _, err := db.ValueLogRewriteOnline(ctx, backenddb.ValueLogRewriteOnlineOptions{
		BatchSize:            32,
		SyncEachBatch:        true,
		RotateActiveSegments: true,
	}); err != nil {
		t.Fatalf("post-rewrite ValueLogRewriteOnline: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("post-rewrite Checkpoint: %v", err)
	}
	if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
		t.Fatalf("post-rewrite AdvanceColumnAssetDurableFallback: %v", err)
	}
	vlogGCStats, err := db.ValueLogGC(ctx, backenddb.ValueLogGCOptions{})
	if err != nil {
		t.Fatalf("post-rewrite ValueLogGC: %v", err)
	}
	if runtime.GOOS != "windows" {
		if vlogGCStats.SegmentsDeleted != vlogGCStats.SegmentsEligible {
			t.Fatalf("post-rewrite ValueLogGC did not delete all eligible segments: %+v", vlogGCStats)
		}
	} else if vlogGCStats.SegmentsDeleted+vlogGCStats.SegmentsPending != vlogGCStats.SegmentsEligible {
		t.Fatalf("post-rewrite ValueLogGC eligible accounting mismatch on Windows: %+v", vlogGCStats)
	}

	gcCandidates := filterExistingTCACandidateRefs(db.ColumnAssetRootDir(), allSuperseded)
	beforeGCTCA := listStoragefuzzTCASegments(t, db.ColumnAssetRootDir())
	for oldTCA := range preRotationTCAPaths {
		if _, ok := beforeGCTCA[oldTCA]; !ok {
			t.Fatalf("pre-rotation v1 .tca segment %s missing before ColumnAssetGC ran", oldTCA)
		}
	}
	gcDryRun := runtime.GOOS == "windows" || !exactDeleteSupported
	gcStats, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
		DryRun:                   gcDryRun,
		TruncateUnpublishedTails: false,
		Detailed:                 true,
		CandidateRefs:            gcCandidates,
	})
	if err != nil {
		t.Fatalf("post-rewrite ColumnAssetGC: %v", err)
	}
	if !gcStats.Plan.Complete || gcStats.Plan.Segments.Unknown != 0 || gcStats.Plan.Segments.Missing != 0 {
		t.Fatalf("post-rewrite ColumnAssetGC plan not clean: %+v", gcStats.Plan.Segments)
	}
	verifyStoragefuzzColumnAssetGCFiles(t, db.ColumnAssetRootDir(), beforeGCTCA, gcStats.Plan, gcStats, !gcDryRun, "key_rotation_gc")

	if runtime.GOOS != "windows" && exactDeleteSupported {
		if gcStats.SegmentsDeleted == 0 || gcStats.SegmentsDeleted != gcStats.Plan.Segments.Reclaimable {
			t.Fatalf("expected Unix ColumnAssetGC to delete all %d reclaimable .tca segments, got %+v", gcStats.Plan.Segments.Reclaimable, gcStats)
		}
		for oldTCA := range preRotationTCAPaths {
			if _, statErr := os.Stat(oldTCA); !os.IsNotExist(statErr) {
				t.Fatalf("physical crypto-shredding failed: pre-rotation v1 .tca segment %s still exists (statErr=%v)", oldTCA, statErr)
			}
		}
	} else {
		if gcStats.SegmentsDeleted != 0 || gcStats.Plan.Segments.Unknown != 0 {
			t.Fatalf("expected Windows dry-run ColumnAssetGC SegmentsDeleted=0 Unknown=0, got %+v", gcStats)
		}
		reclaimablePaths := make(map[string]struct{}, gcStats.Plan.Segments.Reclaimable)
		for _, seg := range gcStats.Plan.SegmentEntries {
			if seg.Status == ColumnAssetReachabilitySegmentReclaimable {
				reclaimablePaths[filepath.Clean(seg.Path)] = struct{}{}
			}
		}
		for oldTCA := range preRotationTCAPaths {
			if _, ok := reclaimablePaths[filepath.Clean(oldTCA)]; !ok {
				t.Fatalf("expected pre-rotation v1 .tca segment %s to be marked Reclaimable on Windows dry-run GC, got entries=%+v", oldTCA, gcStats.Plan.SegmentEntries)
			}
		}
	}

	verifyStoragefuzzEncCollectionParity(t, col, model, docs, keySpace, "post_rewrite_gc_live")
	needles := make([][]byte, 0, len(secretTags)+1)
	for _, tag := range secretTags {
		needles = append(needles, []byte(tag))
	}
	needles = append(needles, []byte(secretNotePrefix))
	assertEncryptedTCANonPlaintextWitness(t, db.ColumnAssetRootDir(), needles)

	if err := mgr.Close(); err != nil {
		t.Fatalf("pre-retire mgr.Close: %v", err)
	}
	mgr = nil
	if err := db.Close(); err != nil {
		t.Fatalf("pre-retire db.Close: %v", err)
	}
	db = nil

	// Phase 4: Retire v1 completely — reopen with {v2}-only keyring and verify
	// 100% document + RunColumnPhysicalQuery parity + healthy post-retirement writes.
	v2DB, v2Mgr, err := openEncrypted(dir, ringV2, false)
	if err != nil {
		t.Fatalf("openEncrypted({v2}-only): %v", err)
	}
	t.Cleanup(func() {
		if v2Mgr != nil {
			_ = v2Mgr.Close()
		}
		if v2DB != nil {
			_ = v2DB.Close()
		}
	})
	v2Col, err := v2Mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection({v2}-only): %v", err)
	}
	verifyStoragefuzzEncCollectionParity(t, v2Col, model, docs, keySpace, "reopen_v2_only")

	// Healthy post-retirement writes + Checkpoint + reopen under {v2}-only.
	applyRoundMutations(v2Col, v2DB, "postretire", 0)
	verifyStoragefuzzEncCollectionParity(t, v2Col, model, docs, keySpace, "post_retirement_writes")
	assertEncryptedTCANonPlaintextWitness(t, v2DB.ColumnAssetRootDir(), needles)

	if err := v2Mgr.Close(); err != nil {
		t.Fatalf("v2Mgr.Close: %v", err)
	}
	v2Mgr = nil
	if err := v2DB.Close(); err != nil {
		t.Fatalf("v2DB.Close: %v", err)
	}
	v2DB = nil

	finalDB, finalMgr, err := openEncrypted(dir, ringV2, false)
	if err != nil {
		t.Fatalf("openEncrypted(final {v2}-only): %v", err)
	}
	t.Cleanup(func() {
		if finalMgr != nil {
			_ = finalMgr.Close()
		}
		if finalDB != nil {
			_ = finalDB.Close()
		}
	})
	finalCol, err := finalMgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("final OpenCollection({v2}-only): %v", err)
	}
	verifyStoragefuzzEncCollectionParity(t, finalCol, model, docs, keySpace, "final_reopen_v2_only")
	finalLiveRefs := columnManifestAssetRefsForCollectionM12A(t, finalDB, finalCol)
	if len(finalLiveRefs) == 0 {
		t.Fatalf("expected non-empty live manifest .tca refs after final {v2}-only reopen")
	}
	finalV1Count, finalV2Count := classifyTCARefsByCipher(t, finalDB.ColumnAssetRootDir(), finalLiveRefs, fcV1, fcV2)
	if finalV1Count != 0 || finalV2Count != len(finalLiveRefs) {
		t.Fatalf("final post-retirement live .tca refs cipher classification: v1=%d v2=%d want v1=0 v2=%d", finalV1Count, finalV2Count, len(finalLiveRefs))
	}
	if err := finalMgr.Close(); err != nil {
		t.Fatalf("finalMgr.Close: %v", err)
	}
	finalMgr = nil
	if err := finalDB.Close(); err != nil {
		t.Fatalf("finalDB.Close: %v", err)
	}
	finalDB = nil

	// Phase 5: Fail-closed negative controls after v1 retirement.
	t.Run("nil_keyring_fail_closed", func(t *testing.T) {
		cDB, cMgr, openErr := openEncrypted(dir, nil, true)
		if openErr != nil {
			if !errors.Is(openErr, crypto.ErrMissingKeyRing) {
				t.Fatalf("open(nil keyring) err=%v want ErrMissingKeyRing", openErr)
			}
			return
		}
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
				t.Fatalf("OpenCollection(nil keyring) err=%v want ErrMissingKeyRing", colErr)
			}
			return
		}
		_, qErr := cCol.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupCount,
			GroupColumn: "tag",
		})
		if !errors.Is(qErr, crypto.ErrMissingKeyRing) {
			t.Fatalf("RunColumnPhysicalQuery(nil keyring) err=%v want ErrMissingKeyRing", qErr)
		}
		_ = cMgr.Close()
		cMgr = nil
		_ = cDB.Close()
		cDB = nil
	})

	t.Run("retired_v1_only_fail_closed", func(t *testing.T) {
		isRetiredErr := func(err error) bool {
			return errors.Is(err, crypto.ErrKeyNotFound) || errors.Is(err, crypto.ErrAuthFailed)
		}
		cDB, cMgr, openErr := openEncrypted(dir, ringV1, true)
		if openErr != nil {
			if !isRetiredErr(openErr) {
				t.Fatalf("open(retired v1-only) err=%v want ErrKeyNotFound or ErrAuthFailed", openErr)
			}
			return
		}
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
			if !isRetiredErr(colErr) {
				t.Fatalf("OpenCollection(retired v1-only) err=%v want ErrKeyNotFound or ErrAuthFailed", colErr)
			}
			return
		}
		_, qErr := cCol.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupCount,
			GroupColumn: "tag",
		})
		if !isRetiredErr(qErr) {
			t.Fatalf("RunColumnPhysicalQuery(retired v1-only) err=%v want ErrKeyNotFound or ErrAuthFailed", qErr)
		}
		_ = cMgr.Close()
		cMgr = nil
		_ = cDB.Close()
		cDB = nil
	})
}

func TestStorageCollectionsEncryptionKeyRotationSmoke(t *testing.T) {
	runStoragefuzzCollectionsEncryptionKeyRotation(t, 64398001, 2, 2, 10)
}

func TestStorageCollectionsEncryptionKeyRotationStress(t *testing.T) {
	if testing.Short() || os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run encrypted collections key rotation stress suite")
	}
	for idx, seed := range []int64{64399001, 64399002} {
		seed := seed
		t.Run(fmt.Sprintf("seed_%d", idx), func(t *testing.T) {
			runStoragefuzzCollectionsEncryptionKeyRotation(t, seed, 4, 4, 18)
		})
	}
}

func TestColumnAssetRewriteForceRewriteAllEligibility(t *testing.T) {
	segDir := filepath.Join(t.TempDir(), "segments")
	makeSeg := func(fileID uint32, status ColumnAssetReachabilitySegmentStatus, protected, reclaimable, unknown int64) ColumnAssetReachabilitySegmentEntry {
		return ColumnAssetReachabilitySegmentEntry{
			Namespace:        "ns",
			FileID:           fileID,
			Path:             filepath.Join(segDir, columnAssetSegmentFileName(fileID)),
			Bytes:            protected + reclaimable + unknown,
			Status:           status,
			ProtectedBytes:   protected,
			ReclaimableBytes: reclaimable,
			UnknownBytes:     unknown,
			RefCount:         1,
		}
	}
	makeRef := func(fileID uint32, partID uint64) ColumnAssetRef {
		return ColumnAssetRef{
			Kind:       ColumnAssetKindTCS1PartImage,
			Namespace:  "ns",
			Generation: 1,
			PartID:     partID,
			FileID:     fileID,
			Offset:     0,
			Length:     64,
		}
	}

	plan := ColumnAssetReachabilityPlan{
		Namespace: "ns",
		Segments: ColumnAssetReachabilitySegmentStats{
			Protected: 3,
			Mixed:     1,
			Unknown:   1,
		},
		SegmentEntries: []ColumnAssetReachabilitySegmentEntry{
			makeSeg(1, ColumnAssetReachabilitySegmentProtected, 64, 0, 0), // pure protected -> eligible only when forceRewriteAll
			makeSeg(2, ColumnAssetReachabilitySegmentMixed, 64, 32, 0),    // mixed -> eligible in both modes
			makeSeg(3, ColumnAssetReachabilitySegmentUnknown, 64, 0, 32),  // unknown -> eligible only when evacuateUnknown
			makeSeg(4, ColumnAssetReachabilitySegmentProtected, 64, 0, 0), // pinned non-manifest -> vetoed
			makeSeg(5, ColumnAssetReachabilitySegmentProtected, 64, 0, 0), // whole-segment quarantine -> vetoed
		},
	}
	sourceMasks := map[ColumnAssetRef]columnAssetReachabilitySourceMask{
		makeRef(1, 1): columnAssetReachabilitySourceActiveManifestMask,
		makeRef(2, 2): columnAssetReachabilitySourceActiveManifestMask,
		makeRef(3, 3): columnAssetReachabilitySourceActiveManifestMask,
		makeRef(4, 4): columnAssetReachabilitySourceActiveManifestMask | columnAssetReachabilitySourcePinnedSnapshotMask,
		makeRef(5, 5): columnAssetReachabilitySourceActiveManifestMask,
	}
	quarantine := []ColumnAssetQuarantineSegment{
		{Namespace: "ns", FileID: 5},
	}

	// Default mode: only mixed segment 2.
	defSegs := columnAssetRewriteEligibleSegmentsWithMode(segDir, plan, sourceMasks, false, false, quarantine)
	if len(defSegs) != 1 || defSegs[2].FileID != 2 {
		t.Fatalf("default eligible=%v want only fileID 2", defSegs)
	}

	// ForceRewriteAll=true, evacuateUnknown=false: protected 1 + mixed 2; vetoes unknown 3, pinned 4, quarantined 5.
	forceSegs := columnAssetRewriteEligibleSegmentsWithMode(segDir, plan, sourceMasks, false, true, quarantine)
	if len(forceSegs) != 2 || forceSegs[1].FileID != 1 || forceSegs[2].FileID != 2 {
		t.Fatalf("forceRewriteAll eligible=%v want fileIDs 1 and 2 only", forceSegs)
	}

	// ForceRewriteAll=true, evacuateUnknown=true: adds unknown 3, still vetoes pinned 4 and quarantined 5.
	bothSegs := columnAssetRewriteEligibleSegmentsWithMode(segDir, plan, sourceMasks, true, true, quarantine)
	if len(bothSegs) != 3 || bothSegs[1].FileID != 1 || bothSegs[2].FileID != 2 || bothSegs[3].FileID != 3 {
		t.Fatalf("forceRewriteAll+evacuateUnknown eligible=%v want fileIDs 1, 2, 3 only", bothSegs)
	}
}
