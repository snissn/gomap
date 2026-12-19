package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/internal/powerlossoracle"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
	"github.com/snissn/gomap/TreeDB/page"
)

type tcaTruncLayout string

const (
	tcaTruncLayoutHybridSidecars tcaTruncLayout = "hybrid_sidecars"
	tcaTruncLayoutColumnShredded tcaTruncLayout = "column_shredded"
)

type tcaTruncMutationKind string

const (
	tcaTruncTrim1Byte     tcaTruncMutationKind = "trim_1_byte"
	tcaTruncMidHeader     tcaTruncMutationKind = "mid_header"
	tcaTruncMidPayload    tcaTruncMutationKind = "mid_payload"
	tcaTruncTruncateEmpty tcaTruncMutationKind = "truncate_empty"
	tcaTruncZeroTail      tcaTruncMutationKind = "zero_tail"
	tcaTruncGarbageTail   tcaTruncMutationKind = "garbage_tail"
)

type tcaTruncMutationPlan struct {
	name   string
	kind   tcaTruncMutationKind
	relTCA string // path relative to DB root
	offset int64
	length int64
}

func materializeTCATruncClone(t testing.TB, model *powerlossoracle.Model, label string) (string, func()) {
	t.Helper()
	cloneDir := filepath.Join(t.TempDir(), label)
	if err := model.MaterializeStable(cloneDir); err != nil {
		t.Fatalf("%s: MaterializeStable: %v", label, err)
	}
	rawRelease, err := model.InstallStableIdentityOverrides(cloneDir)
	if err != nil {
		t.Fatalf("%s: InstallStableIdentityOverrides: %v", label, err)
	}
	var once sync.Once
	release := func() {
		once.Do(rawRelease)
	}
	// Register immediately so a t.Fatalf during mutation never leaks overrides.
	t.Cleanup(release)
	return cloneDir, release
}

func isExpectedTCACorruptionErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, backenddb.ErrNoRecoverableMeta) ||
		errors.Is(err, crypto.ErrAuthFailed) ||
		errors.Is(err, crypto.ErrMissingKeyRing) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"corrupt",
		"checksum",
		"mismatch",
		"eof",
		"exceeds",
		"truncated",
		"short",
		"invalid",
		"bad magic",
		"dependency",
		"no recoverable",
		"auth",
		"decrypt",
		"length",
		"size",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

func applyTCATruncMutation(t testing.TB, dir string, plan tcaTruncMutationPlan, seed int64) {
	t.Helper()
	fullPath := filepath.Join(dir, plan.relTCA)
	raw, err := os.ReadFile(fullPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", plan.relTCA, err)
	}
	switch plan.kind {
	case tcaTruncTrim1Byte, tcaTruncMidHeader, tcaTruncMidPayload, tcaTruncTruncateEmpty:
		cut := plan.offset
		if cut < 0 {
			cut = 0
		}
		if cut > int64(len(raw)) {
			cut = int64(len(raw))
		}
		if err := os.Truncate(fullPath, cut); err != nil {
			t.Fatalf("Truncate(%s, %d): %v", plan.relTCA, cut, err)
		}
	case tcaTruncZeroTail:
		start := plan.offset
		end := start + plan.length
		if start < 0 {
			start = 0
		}
		if end > int64(len(raw)) {
			end = int64(len(raw))
		}
		for i := start; i < end; i++ {
			raw[i] = 0
		}
		if err := os.WriteFile(fullPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile(zero_tail %s): %v", plan.relTCA, err)
		}
	case tcaTruncGarbageTail:
		start := plan.offset
		end := start + plan.length
		if start < 0 {
			start = 0
		}
		if end > int64(len(raw)) {
			end = int64(len(raw))
		}
		rng := rand.New(rand.NewSource(seed ^ start ^ (end << 16)))
		for i := start; i < end; i++ {
			raw[i] ^= byte(1 + rng.Intn(255))
		}
		if err := os.WriteFile(fullPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile(garbage_tail %s): %v", plan.relTCA, err)
		}
	default:
		t.Fatalf("unknown tcaTruncMutationKind %q", plan.kind)
	}
}

type tcaTruncProbeResult struct {
	openErr          error
	openColErr       error
	groupQueryErr    error
	hourQueryErr     error
	getErr           error
	silentCorruptErr error
	panicked         bool
	panicVal         any
	panicStack       string
}

func (r tcaTruncProbeResult) anyFailClosedErr() error {
	for _, err := range []error{r.openErr, r.openColErr, r.groupQueryErr, r.hourQueryErr, r.getErr} {
		if err != nil {
			return err
		}
	}
	return nil
}

func probeTCATruncatedDB(
	dir string,
	colName string,
	ring crypto.KeyRing,
	model *storagefuzz.Model,
	docs map[string]storagefuzzEncDoc,
	keySpace []string,
) (res tcaTruncProbeResult) {
	defer func() {
		if r := recover(); r != nil {
			res.panicked = true
			res.panicVal = r
			res.panicStack = string(debug.Stack())
		}
	}()

	db, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		CommandWAL:             true,
		Durability:             backenddb.DurabilityDurable,
		EncryptionKeyRing:      ring,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		res.openErr = err
		return res
	}
	mgr := NewCollectionManager(db)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	col, err := mgr.OpenCollection(colName)
	if err != nil {
		res.openColErr = err
		return res
	}

	wantTagCounts := make(map[string]int)
	wantHourCounts := make(map[string]int)
	for _, doc := range docs {
		wantTagCounts[doc.Tag]++
		hourKey := fmt.Sprintf("hour_%02d", time.UnixMicro(doc.TimeUS).UTC().Hour())
		wantHourCounts[hourKey]++
	}

	// 1. Physical GroupCount query on dictionary/string column with duplicate
	// bucket rejection and exact histogram parity.
	groupRes, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "tag",
	})
	if err != nil {
		res.groupQueryErr = err
	} else {
		gotTagCounts := make(map[string]int, len(groupRes.Groups))
		for _, g := range groupRes.Groups {
			if _, dup := gotTagCounts[g.Key]; dup {
				res.silentCorruptErr = fmt.Errorf("GroupCount returned duplicate bucket %q", g.Key)
				return res
			}
			gotTagCounts[g.Key] = g.Count
		}
		if len(gotTagCounts) != len(wantTagCounts) {
			res.silentCorruptErr = fmt.Errorf("GroupCount silently returned wrong groups=%v want %v", gotTagCounts, wantTagCounts)
			return res
		}
		for tag, wantN := range wantTagCounts {
			if gotTagCounts[tag] != wantN {
				res.silentCorruptErr = fmt.Errorf("GroupCount[%q] silently returned %d want %d (all=%v)", tag, gotTagCounts[tag], wantN, gotTagCounts)
				return res
			}
		}
	}

	// 2. Physical HourCount query on int64 column with duplicate bucket
	// rejection and exact per-hour histogram parity.
	hourRes, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryHourCount,
		ValueColumn: "time_us",
	})
	if err != nil {
		res.hourQueryErr = err
	} else {
		gotHourCounts := make(map[string]int, len(hourRes.Groups))
		totalRows := 0
		for _, g := range hourRes.Groups {
			if _, dup := gotHourCounts[g.Key]; dup {
				res.silentCorruptErr = fmt.Errorf("HourCount returned duplicate hour bucket %q", g.Key)
				return res
			}
			gotHourCounts[g.Key] = g.Count
			totalRows += g.Count
		}
		if totalRows != len(docs) {
			res.silentCorruptErr = fmt.Errorf("HourCount silently returned totalRows=%d want %d", totalRows, len(docs))
			return res
		}
		if len(gotHourCounts) != len(wantHourCounts) {
			res.silentCorruptErr = fmt.Errorf("HourCount bucket count=%d want %d (got=%v want=%v)", len(gotHourCounts), len(wantHourCounts), gotHourCounts, wantHourCounts)
			return res
		}
		for hk, wantN := range wantHourCounts {
			if gotHourCounts[hk] != wantN {
				res.silentCorruptErr = fmt.Errorf("HourCount[%q] silently returned %d want %d", hk, gotHourCounts[hk], wantN)
				return res
			}
		}
	}

	// 3. Point GetInto reads for all known document IDs — validate EVERY
	// successful read immediately so a later error cannot mask corrupt bytes.
	gotMap := make(map[string][]byte, len(docs))
	for _, id := range keySpace {
		raw, found, err := col.GetInto([]byte(id), nil)
		if err != nil {
			res.getErr = err
			break
		}
		wantDoc, wantFound := docs[id]
		if found != wantFound {
			res.silentCorruptErr = fmt.Errorf("GetInto(%s) found=%v want %v without error", id, found, wantFound)
			return res
		}
		if !found {
			continue
		}
		var doc storagefuzzEncDoc
		if err := json.Unmarshal(raw, &doc); err != nil {
			res.silentCorruptErr = fmt.Errorf("GetInto(%s) returned corrupt JSON %q without error: %v", id, string(raw), err)
			return res
		}
		gotCanon := doc.canonicalJSON()
		if string(gotCanon) != string(wantDoc.canonicalJSON()) {
			res.silentCorruptErr = fmt.Errorf("GetInto(%s) silently returned wrong doc %s want %s", id, string(gotCanon), string(wantDoc.canonicalJSON()))
			return res
		}
		gotMap[id] = gotCanon
	}
	if res.getErr == nil {
		if err := model.EqualMap(gotMap); err != nil {
			res.silentCorruptErr = fmt.Errorf("GetInto silently returned mismatched document set: %v", err)
			return res
		}
	}
	return res
}

// runDirectTCADecoderWitness directly exercises the production .tca block
// decoder & AEAD/checksum verifiers against a live ref slice so coverage does
// not rely solely on backenddb.Open's durable dependency check.
func runDirectTCADecoderWitness(t *testing.T, segPath string, ref ColumnAssetRef, ring crypto.KeyRing, encrypted bool) {
	t.Helper()
	raw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("direct witness ReadFile(%s): %v", segPath, err)
	}
	if ref.Offset < 0 || ref.Length <= 0 || ref.Offset+ref.Length > int64(len(raw)) {
		t.Fatalf("direct witness invalid ref bounds %+v for file len=%d", ref, len(raw))
	}
	slice := append([]byte(nil), raw[ref.Offset:ref.Offset+ref.Length]...)

	if encrypted {
		if !hasColumnAssetEncryptedEnvelope(slice) {
			t.Fatalf("direct witness expected encrypted TCAE envelope in %s ref=%+v", segPath, ref)
		}
		fc, err := crypto.NewFrameCipher(ring)
		if err != nil {
			t.Fatalf("NewFrameCipher: %v", err)
		}
		// Positive control: intact block opens cleanly.
		if _, err := OpenColumnAssetBlock(fc, ref.FileID, ref.Offset, slice); err != nil {
			t.Fatalf("OpenColumnAssetBlock(intact): %v", err)
		}
		// Truncated encrypted envelopes (>= columnAssetEncryptedOverhead bytes)
		// must fail closed with zero panics.
		minEncLen := int(columnAssetEncryptedOverhead)
		for _, cut := range []int{len(slice) - 1, len(slice) / 2, minEncLen} {
			if cut < minEncLen || cut >= len(slice) {
				continue
			}
			var panicked bool
			func() {
				defer func() {
					if recover() != nil {
						panicked = true
					}
				}()
				_, decErr := OpenColumnAssetBlock(fc, ref.FileID, ref.Offset, slice[:cut])
				if decErr == nil {
					t.Fatalf("OpenColumnAssetBlock(truncated cut=%d/%d) succeeded, want error", cut, len(slice))
				}
			}()
			if panicked {
				t.Fatalf("OpenColumnAssetBlock(truncated cut=%d/%d) panicked", cut, len(slice))
			}
		}
		// Tampered AEAD tag must fail closed with crypto.ErrAuthFailed.
		tampered := append([]byte(nil), slice...)
		tampered[len(tampered)-1] ^= 0x5A
		if _, decErr := OpenColumnAssetBlock(fc, ref.FileID, ref.Offset, tampered); !errors.Is(decErr, crypto.ErrAuthFailed) {
			t.Fatalf("OpenColumnAssetBlock(tampered tag) err=%v, want crypto.ErrAuthFailed", decErr)
		}
		return
	}

	// Unencrypted .tca checksum witness: intact checksum matches, and tampered
	// or truncated slices fail checksum verification.
	if gotSum := page.Checksum(slice); gotSum != ref.Checksum {
		t.Fatalf("direct witness intact checksum=%d want %d", gotSum, ref.Checksum)
	}
	tampered := append([]byte(nil), slice...)
	tampered[len(tampered)-1] ^= 0x5A
	if gotSum := page.Checksum(tampered); gotSum == ref.Checksum {
		t.Fatalf("direct witness tampered slice unexpectedly preserved checksum=%d", gotSum)
	}
	if len(slice) > 1 {
		if gotSum := page.Checksum(slice[:len(slice)-1]); gotSum == ref.Checksum {
			t.Fatalf("direct witness 1-byte truncated slice unexpectedly preserved checksum=%d", gotSum)
		}
	}
}

func runTCATruncationCase(t *testing.T, layout tcaTruncLayout, encrypted bool, seed int64, rounds int, batchSize int, stress bool) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()

	var ring crypto.KeyRing
	if encrypted {
		ring = newStoragefuzzEncKeyRing(t, 21, byte(0x41+(seed&0x3f)))
	}

	const colName = "tca_trunc_events"
	db, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		CommandWAL:             true,
		Durability:             backenddb.DurabilityDurable,
		EncryptionKeyRing:      ring,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open(initial): %v", err)
	}
	mgr := NewCollectionManager(db)
	t.Cleanup(func() {
		if mgr != nil {
			_ = mgr.Close()
		}
		if db != nil {
			_ = db.Close()
		}
	})

	compatCfg := testTypedStorageCompatibilityConfig(ColumnRetainedPayloadFull)
	var colOpts CollectionOptions
	switch layout {
	case tcaTruncLayoutHybridSidecars:
		colOpts = CollectionOptions{
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns:           compatCfg.Columns,
				AggregateMetadata: compatCfg.AggregateMetadata,
			},
		}
	case tcaTruncLayoutColumnShredded:
		const shreddedOptsJSON = `{
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"columns": [
					{"name": "time_us", "path": "time_us", "value_type": "int64"},
					{"name": "tag", "path": "tag", "value_type": "string"},
					{"name": "note", "path": "note", "value_type": "string"}
				],
				"retained_payload": "non-column",
				"retained_payload_encoding": "semantic-stream-v1",
				"reconstruction": "retained-payload-and-columns"
			}
		}`
		if err := json.Unmarshal([]byte(shreddedOptsJSON), &colOpts); err != nil {
			t.Fatalf("unmarshal column_shredded options: %v", err)
		}
	default:
		t.Fatalf("unknown tcaTruncLayout %q", layout)
	}

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    colName,
		Options: colOpts,
	}); err != nil {
		t.Fatalf("CreateCollection(%s): %v", layout, err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	tags := []string{"alpha-stream", "bravo-stream", "charlie-stream"}
	const baseTimeUS = int64(1_700_000_000_000_000)

	rng := rand.New(rand.NewSource(seed))
	model := storagefuzz.NewModel()
	docs := make(map[string]storagefuzzEncDoc)
	var keySpace []string
	keySeen := make(map[string]struct{})
	addKey := func(id string) {
		if _, ok := keySeen[id]; !ok {
			keySeen[id] = struct{}{}
			keySpace = append(keySpace, id)
		}
	}

	for r := 0; r < rounds; r++ {
		ids := make([][]byte, batchSize)
		payloads := make([][]byte, batchSize)
		for i := 0; i < batchSize; i++ {
			id := fmt.Sprintf("ev_%02d_%03d", r, i)
			addKey(id)
			doc := storagefuzzEncDoc{
				TimeUS: baseTimeUS + int64(r*batchSize+i)*3_600_000_000,
				Tag:    tags[(r+i+rng.Intn(len(tags)))%len(tags)],
				Note:   fmt.Sprintf("tca-trunc-note-%02d-%03d", r, i),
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

		// Update one doc and delete one doc per round to exercise mixed parts.
		if len(keySpace) > 4 {
			updID := keySpace[rng.Intn(len(keySpace))]
			if _, ok := docs[updID]; ok {
				updated := storagefuzzEncDoc{
					TimeUS: baseTimeUS + int64(500+r*16)*3_600_000_000,
					Tag:    tags[(r+1)%len(tags)],
					Note:   fmt.Sprintf("tca-trunc-updated-%02d", r),
				}
				raw := updated.canonicalJSON()
				if found, changed, err := col.Update([]byte(updID), func(_ []byte) ([]byte, bool, error) {
					return raw, true, nil
				}); err != nil || !found || !changed {
					t.Fatalf("round %d Update(%s): found=%v changed=%v err=%v", r, updID, found, changed, err)
				}
				docs[updID] = updated
				model.Set([]byte(updID), raw)
			}
		}
		if len(docs) > 4 {
			for _, delID := range keySpace {
				if _, ok := docs[delID]; ok {
					deleted, err := col.DeleteDocument([]byte(delID))
					if err != nil || !deleted {
						t.Fatalf("round %d DeleteDocument(%s): deleted=%v err=%v", r, delID, deleted, err)
					}
					delete(docs, delID)
					model.Delete([]byte(delID))
					break
				}
			}
		}

		if _, err := col.CompactStorage(ctx, CompactStorageOptions{}); err != nil {
			t.Fatalf("round %d CompactStorage: %v", r, err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("round %d Checkpoint: %v", r, err)
		}
	}

	// Compaction may skip GC and leave a valid pre-compaction fallback.
	// Make both durable roots depend on the generation we are about to damage.
	if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
		t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
	}

	// Capture live manifest refs before closing so we target genuinely live .tca blocks.
	liveRefs := columnManifestAssetRefsForCollectionM12A(t, db, col)
	if len(liveRefs) == 0 {
		t.Fatalf("%s(enc=%v): expected >=1 live manifest .tca asset ref after CompactStorage", layout, encrypted)
	}
	assetRootDir := db.ColumnAssetRootDir()

	// Map each unique live .tca file to its highest-offset live ref so we can
	// apply precise header/payload/tail mutations.
	type liveSegInfo struct {
		relPath string
		absPath string
		size    int64
		ref     ColumnAssetRef
	}
	segMap := make(map[string]liveSegInfo)
	for _, ref := range liveRefs {
		segPath, err := columnAssetSegmentPath(assetRootDir, ref)
		if err != nil {
			continue
		}
		info, err := os.Stat(segPath)
		if err != nil || info.Size() <= 0 {
			continue
		}
		rel, err := filepath.Rel(dir, segPath)
		if err != nil {
			t.Fatalf("Rel(%s): %v", segPath, err)
		}
		prev, exists := segMap[rel]
		if !exists || ref.Offset > prev.ref.Offset {
			segMap[rel] = liveSegInfo{
				relPath: rel,
				absPath: segPath,
				size:    info.Size(),
				ref:     ref,
			}
		}
	}
	if len(segMap) == 0 {
		t.Fatalf("%s(enc=%v): could not resolve any live .tca segment files on disk", layout, encrypted)
	}

	var liveSegs []liveSegInfo
	for _, s := range segMap {
		liveSegs = append(liveSegs, s)
	}
	sort.Slice(liveSegs, func(i, j int) bool {
		if liveSegs[i].size != liveSegs[j].size {
			return liveSegs[i].size > liveSegs[j].size
		}
		return liveSegs[i].relPath < liveSegs[j].relPath
	})

	// Cleanly close source DB before cloning.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	mgr = nil
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	db = nil

	// Direct production decoder / AEAD / checksum witness on the primary live ref.
	runDirectTCADecoderWitness(t, liveSegs[0].absPath, liveSegs[0].ref, ring, encrypted)

	closedModel, err := powerlossoracle.Capture(dir)
	if err != nil {
		t.Fatalf("powerlossoracle.Capture(closed): %v", err)
	}

	// Positive control: intact clone with preserved physical identities opens
	// cleanly and matches all docs & column queries.
	posDir, releasePos := materializeTCATruncClone(t, closedModel, "tca_positive")
	posRes := probeTCATruncatedDB(posDir, colName, ring, model, docs, keySpace)
	releasePos()
	if posRes.panicked {
		t.Fatalf("positive control panicked: %v\n%s", posRes.panicVal, posRes.panicStack)
	}
	if posRes.silentCorruptErr != nil {
		t.Fatalf("positive control silent mismatch: %v", posRes.silentCorruptErr)
	}
	if err := posRes.anyFailClosedErr(); err != nil {
		t.Fatalf("positive control failed unexpectedly: %v", err)
	}

	// Build mutation plans against live .tca segment(s).
	segLimit := 1
	if stress && len(liveSegs) > 1 {
		segLimit = len(liveSegs)
	}

	var plans []tcaTruncMutationPlan
	for sIdx := 0; sIdx < segLimit; sIdx++ {
		seg := liveSegs[sIdx]
		ref := seg.ref
		refEnd := ref.Offset + ref.Length
		if refEnd > seg.size {
			refEnd = seg.size
		}
		tailLen := int64(64)
		if ref.Length/3 < tailLen {
			tailLen = ref.Length / 3
		}
		if tailLen < 1 {
			tailLen = 1
		}
		tailOff := refEnd - tailLen
		if tailOff < ref.Offset {
			tailOff = ref.Offset
		}
		midHeaderOff := ref.Offset + 3
		if encrypted && ref.Length > int64(columnAssetEncryptedHeaderLen+8) {
			midHeaderOff = ref.Offset + int64(columnAssetEncryptedHeaderLen) + 4
		}
		midPayloadOff := ref.Offset + ref.Length/2
		if midPayloadOff <= ref.Offset && refEnd > ref.Offset+1 {
			midPayloadOff = ref.Offset + 1
		}

		prefix := fmt.Sprintf("seg%d", sIdx)
		plans = append(plans,
			tcaTruncMutationPlan{
				name:   prefix + "_trim_1_byte",
				kind:   tcaTruncTrim1Byte,
				relTCA: seg.relPath,
				offset: refEnd - 1, // exact 1-byte cut into live ref so trailing bytes cannot absorb it
			},
			tcaTruncMutationPlan{
				name:   prefix + "_mid_header",
				kind:   tcaTruncMidHeader,
				relTCA: seg.relPath,
				offset: midHeaderOff,
			},
			tcaTruncMutationPlan{
				name:   prefix + "_mid_payload",
				kind:   tcaTruncMidPayload,
				relTCA: seg.relPath,
				offset: midPayloadOff,
			},
			tcaTruncMutationPlan{
				name:   prefix + "_truncate_empty",
				kind:   tcaTruncTruncateEmpty,
				relTCA: seg.relPath,
				offset: 0,
			},
			tcaTruncMutationPlan{
				name:   prefix + "_zero_tail",
				kind:   tcaTruncZeroTail,
				relTCA: seg.relPath,
				offset: tailOff,
				length: refEnd - tailOff,
			},
			tcaTruncMutationPlan{
				name:   prefix + "_garbage_tail",
				kind:   tcaTruncGarbageTail,
				relTCA: seg.relPath,
				offset: tailOff,
				length: refEnd - tailOff,
			},
		)

		if stress && refEnd > 2 {
			for k := 0; k < 6; k++ {
				cut := int64(1 + rng.Int63n(refEnd-1))
				plans = append(plans, tcaTruncMutationPlan{
					name:   fmt.Sprintf("%s_rand_cut_%d", prefix, k),
					kind:   tcaTruncMidPayload,
					relTCA: seg.relPath,
					offset: cut,
				})
			}
		}
	}

	for idx, plan := range plans {
		cloneDir, release := materializeTCATruncClone(t, closedModel, fmt.Sprintf("mut_%02d_%s", idx, plan.name))
		applyTCATruncMutation(t, cloneDir, plan, seed+int64(idx*31+7))

		res := probeTCATruncatedDB(cloneDir, colName, ring, model, docs, keySpace)
		release()
		if res.panicked {
			t.Fatalf("%s(enc=%v) [%s %s off=%d len=%d]: PANIC during reopen/read: %v\n%s",
				layout, encrypted, plan.relTCA, plan.name, plan.offset, plan.length, res.panicVal, res.panicStack)
		}
		if res.silentCorruptErr != nil {
			t.Fatalf("%s(enc=%v) [%s %s off=%d len=%d]: SILENT CORRUPTION: %v",
				layout, encrypted, plan.relTCA, plan.name, plan.offset, plan.length, res.silentCorruptErr)
		}
		failErr := res.anyFailClosedErr()
		if failErr == nil {
			t.Fatalf("%s(enc=%v) [%s %s off=%d len=%d]: corrupted live .tca unexpectedly succeeded on all reads without error (expected fail-closed)",
				layout, encrypted, plan.relTCA, plan.name, plan.offset, plan.length)
		}
		if !isExpectedTCACorruptionErr(failErr) {
			t.Fatalf("%s(enc=%v) [%s %s off=%d len=%d]: unexpected non-corruption error: %v",
				layout, encrypted, plan.relTCA, plan.name, plan.offset, plan.length, failErr)
		}
	}
}

func TestStorageTCATruncationSmoke(t *testing.T) {
	cases := []struct {
		name      string
		layout    tcaTruncLayout
		encrypted bool
		seed      int64
	}{
		{"hybrid_unenc", tcaTruncLayoutHybridSidecars, false, 65675001},
		{"hybrid_enc", tcaTruncLayoutHybridSidecars, true, 65675002},
		{"shredded_unenc", tcaTruncLayoutColumnShredded, false, 65675003},
		{"shredded_enc", tcaTruncLayoutColumnShredded, true, 65675004},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			runTCATruncationCase(t, tc.layout, tc.encrypted, tc.seed, 2, 10, false)
		})
	}
}

func TestStorageTCATruncationStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run TCA truncation stress suite")
	}

	layouts := []tcaTruncLayout{
		tcaTruncLayoutHybridSidecars,
		tcaTruncLayoutColumnShredded,
	}
	for lIdx, layout := range layouts {
		layout := layout
		for _, encrypted := range []bool{false, true} {
			encrypted := encrypted
			encLabel := "unenc"
			encBit := 0
			if encrypted {
				encLabel = "enc"
				encBit = 1
			}
			for sIdx := 0; sIdx < 2; sIdx++ {
				seed := int64(65676000 + lIdx*100 + encBit*10 + sIdx)
				t.Run(fmt.Sprintf("%s_%s_seed%d", layout, encLabel, sIdx), func(t *testing.T) {
					runTCATruncationCase(t, layout, encrypted, seed, 4, 16, true)
				})
			}
		}
	}
}
