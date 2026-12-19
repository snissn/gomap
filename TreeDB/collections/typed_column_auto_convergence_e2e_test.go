package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func ac4WaitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("timed out after %v waiting for %s", timeout, desc)
	}
}

func ac4MixedColumnsConfig(base *ColumnStoreConfig) *ColumnStoreConfig {
	cfg := base.copy()
	cfg.RetainedPayload = ColumnRetainedPayloadNonColumn
	cfg.Columns = []ColumnStoreColumn{
		{
			Name:      "time_us",
			Path:      "time_us",
			ValueType: ColumnStoreValueInt64,
			Owner:     TypedStorageOwnerColumnPart,
		},
		{
			Name:      "minlz_val",
			Path:      "minlz_val",
			ValueType: ColumnStoreValueInt64,
			Nullable:  true,
			Owner:     TypedStorageOwnerColumnPart,
		},
		{
			Name:       "collection",
			Path:       "collection",
			ValueType:  ColumnStoreValueString,
			Owner:      TypedStorageOwnerColumnPart,
			Dictionary: true,
		},
		{
			Name:      "text",
			Path:      "text",
			ValueType: ColumnStoreValueString,
			Owner:     TypedStorageOwnerColumnPart,
		},
		{
			Name:      "entropy_blob",
			Path:      "entropy_blob",
			ValueType: ColumnStoreValueBytes,
			Owner:     TypedStorageOwnerColumnPart,
		},
	}
	cfg.SortKey = []ColumnSortKey{
		{Column: "time_us"},
	}
	return &cfg
}

// ac4MakeMixedDocs generates rows exercising all three per-column AutoCodec
// outcomes plus automatic dictionary rollup counts:
//   - minlz_val: repeated pseudo-random int64 runs -> CompressionMinLZ
//   - collection: skewed low-cardinality dictionary string -> CompressionZSTD + auto_count_by_collection
//   - text: compressible high-cardinality prose -> CompressionZSTD
//   - entropy_blob: 32 random bytes per row -> CompressionNone
func ac4MakeMixedDocs(startIdx, count int, seed int64) ([][]byte, [][]byte, map[string]int64) {
	rng := rand.New(rand.NewSource(seed))
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	collectionCounts := make(map[string]int64)

	collectionsVocab := make([]string, 32)
	for i := range collectionsVocab {
		collectionsVocab[i] = fmt.Sprintf("app.bsky.feed.kind_%02d", i)
	}
	motif := [16]int{0, 1, 0, 2, 0, 1, 3, 0, 0, 1, 2, 0, 4, 0, 1, 0}

	minlzState := uint64(0x9e3779b97f4a7c15) ^ uint64(seed)
	if minlzState == 0 {
		minlzState = 0x2468ace113579bdf
	}
	var curMinLZ int64
	minlzRunRem := 0

	// Skewed 16-char alphabet without repeated multi-byte substrings: LZ77-only
	// MinLZ achieves modest savings while ZSTD entropy coding shrinks by >45%.
	skewedAlphabet := "aaaaaabbbbcccdddeeffgghhiijjklmn"

	var blobBuf [32]byte
	var textBuf [48]byte
	var sb strings.Builder
	sb.Grow(512)

	for i := 0; i < count; i++ {
		idx := startIdx + i
		id := fmt.Sprintf("ac4-%07d", idx)
		ts := int64(1736000000000000) + int64(idx)*1000
		if minlzRunRem == 0 {
			minlzState ^= minlzState << 13
			minlzState ^= minlzState >> 7
			minlzState ^= minlzState << 17
			curMinLZ = int64(minlzState)
			minlzRunRem = 5 + int(minlzState%6)
		}
		minlzRunRem--

		var colIdx int
		if (i/16)%2 == 0 {
			colIdx = motif[i%16]
		} else {
			r := rng.Intn(100)
			switch {
			case r < 55:
				colIdx = r % 3
			case r < 85:
				colIdx = 3 + (r % 9)
			default:
				colIdx = 12 + (r % 20)
			}
		}
		colVal := collectionsVocab[colIdx]
		collectionCounts[colVal]++

		for j := range blobBuf {
			blobBuf[j] = byte(rng.Intn(256))
		}
		for j := range textBuf {
			textBuf[j] = skewedAlphabet[rng.Intn(len(skewedAlphabet))]
		}

		sb.Reset()
		sb.WriteString(`{"_id":"`)
		sb.WriteString(id)
		sb.WriteString(`","time_us":`)
		fmt.Fprintf(&sb, "%d", ts)
		sb.WriteString(`,"minlz_val":`)
		fmt.Fprintf(&sb, "%d", curMinLZ)
		sb.WriteString(`,"collection":"`)
		sb.WriteString(colVal)
		sb.WriteString(`","text":"`)
		sb.Write(textBuf[:])
		sb.WriteString(`","entropy_blob":[`)
		for j, b := range blobBuf {
			if j > 0 {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "%d", b)
		}
		sb.WriteString(`],"note":"retained-`)
		fmt.Fprintf(&sb, "%04d", idx%64)
		sb.WriteString(`"}`)

		ids[i] = []byte(id)
		docs[i] = []byte(sb.String())
	}
	return ids, docs, collectionCounts
}

func ac4MergeCountMaps(dst, src map[string]int64) {
	for k, v := range src {
		dst[k] += v
	}
}

func ac4DirTCABytesAndFiles(t testing.TB, dir string) (int64, int) {
	t.Helper()
	var total int64
	var files int
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".tca") {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		total += info.Size()
		files++
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return total, files
}

func ac4InspectActiveRollupCoverage(t testing.TB, col *Collection, aggName string) (found bool, coveredParts, coveredRows uint64) {
	t.Helper()
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotView()
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotView: %v", err)
	}
	defer closeView()
	for _, r := range view.AggregateRollups {
		if r.Name == aggName {
			return true, r.CoveredPartCount, r.CoveredRows
		}
	}
	return false, 0, 0
}

func ac4VerifyGroupCountResult(t *testing.T, res ColumnPhysicalQueryResult, want map[string]int64) {
	t.Helper()
	if len(res.Groups) != len(want) {
		t.Fatalf("group count=%d want %d (groups=%+v)", len(res.Groups), len(want), res.Groups)
	}
	for _, g := range res.Groups {
		expected, ok := want[g.Key]
		if !ok {
			t.Fatalf("unexpected group key %q count=%d", g.Key, g.Count)
		}
		if int64(g.Count) != expected {
			t.Fatalf("group %q count=%d want %d", g.Key, g.Count, expected)
		}
	}
}

func TestTypedColumnAutoConvergenceConfigNormalizationAndSchemaHash(t *testing.T) {
	preset := DefaultAutoConvergenceTypedStorageConfig()
	if preset == nil {
		t.Fatal("DefaultAutoConvergenceTypedStorageConfig returned nil")
	}
	if !preset.Enabled {
		t.Fatal("preset.Enabled=false want true")
	}
	if preset.CompressionPolicy != TypedColumnTieredAutoCodec {
		t.Fatalf("preset.CompressionPolicy=%q want %q", preset.CompressionPolicy, TypedColumnTieredAutoCodec)
	}
	if !preset.AutoAggregateMetadata {
		t.Fatal("preset.AutoAggregateMetadata=false want true")
	}
	if preset.AutoCompaction == nil {
		t.Fatal("preset.AutoCompaction=nil want non-nil")
	}
	if !preset.AutoCompaction.Enabled ||
		!preset.AutoCompaction.AdaptiveTargetRows ||
		!preset.AutoCompaction.IdleTailMerge ||
		!preset.AutoCompaction.AutoConsolidateRollups ||
		preset.AutoCompaction.DisableEagerGC {
		t.Fatalf("unexpected preset.AutoCompaction defaults: %+v", *preset.AutoCompaction)
	}

	cfg := ac4MixedColumnsConfig(preset)
	norm, err := normalizeColumnStoreConfig("ac4_cfg", cfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(preset): %v", err)
	}
	if norm.AutoCompaction == nil || !norm.AutoCompaction.Enabled {
		t.Fatalf("normalized AutoCompaction=%+v want enabled", norm.AutoCompaction)
	}

	// Deep copy independence and equality checks.
	cloned := norm.copy()
	if !columnStoreConfigEqual(norm, &cloned) {
		t.Fatal("expected normalized config and its copy to be equal")
	}
	cloned.AutoCompaction.L0CompactThresholdParts = 11
	if norm.AutoCompaction.L0CompactThresholdParts == 11 {
		t.Fatal("mutating copy mutated original AutoCompaction")
	}
	if columnStoreConfigEqual(norm, &cloned) {
		t.Fatal("expected columnStoreConfigEqual to detect AutoCompaction field change")
	}
	clonedNil := norm.copy()
	clonedNil.AutoCompaction = nil
	if columnStoreConfigEqual(norm, &clonedNil) {
		t.Fatal("expected columnStoreConfigEqual to detect nil vs non-nil AutoCompaction")
	}

	// Zero-value backward compatibility: AutoCompaction==nil and Enabled:false
	// must produce identical schema hashes, while Enabled:true and tuning knobs
	// must change the schema hash.
	baseNil := ac4MixedColumnsConfig(&ColumnStoreConfig{
		Enabled:           true,
		CompressionPolicy: TypedColumnTieredAutoCodec,
	})
	baseDisabled := baseNil.copy()
	baseDisabled.AutoCompaction = &TypedStorageAutoCompactionConfig{
		Enabled:                 false,
		L0CompactThresholdParts: 7,
	}
	normNil, err := normalizeColumnStoreConfig("ac4_hash", baseNil)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(nil): %v", err)
	}
	normDisabled, err := normalizeColumnStoreConfig("ac4_hash", &baseDisabled)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(disabled): %v", err)
	}
	if normDisabled.AutoCompaction == nil || normDisabled.AutoCompaction.Enabled {
		t.Fatalf("disabled AutoCompaction must stay Enabled=false, got %+v", normDisabled.AutoCompaction)
	}
	if normNil.SchemaHash != normDisabled.SchemaHash {
		t.Fatalf("schema hash drifted between AutoCompaction=nil (%d) and Enabled=false (%d)", normNil.SchemaHash, normDisabled.SchemaHash)
	}

	baseEnabled := baseNil.copy()
	baseEnabled.AutoCompaction = &TypedStorageAutoCompactionConfig{
		Enabled:                true,
		AdaptiveTargetRows:     true,
		IdleTailMerge:          true,
		AutoConsolidateRollups: true,
	}
	normEnabled, err := normalizeColumnStoreConfig("ac4_hash", &baseEnabled)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(enabled): %v", err)
	}
	if normEnabled.SchemaHash == normNil.SchemaHash {
		t.Fatalf("expected enabled AutoCompaction to change schema hash (%d)", normEnabled.SchemaHash)
	}
	baseEnabledTuned := baseEnabled.copy()
	baseEnabledTuned.AutoCompaction.IdleQuiesceDelayMillis = 250
	normEnabledTuned, err := normalizeColumnStoreConfig("ac4_hash", &baseEnabledTuned)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(enabled tuned): %v", err)
	}
	if normEnabledTuned.SchemaHash == normEnabled.SchemaHash {
		t.Fatalf("expected AutoCompaction tuning change to change schema hash (%d)", normEnabledTuned.SchemaHash)
	}

	// Negative numeric values must fail closed regardless of Enabled flag.
	negCases := []struct {
		name string
		ac   TypedStorageAutoCompactionConfig
	}{
		{name: "neg_l0_threshold", ac: TypedStorageAutoCompactionConfig{Enabled: true, L0CompactThresholdParts: -1}},
		{name: "neg_target_rows", ac: TypedStorageAutoCompactionConfig{Enabled: true, TargetMergedPartRows: -10}},
		{name: "neg_quiesce_ms", ac: TypedStorageAutoCompactionConfig{Enabled: true, IdleQuiesceDelayMillis: -5}},
		{name: "neg_rollup_min_parts", ac: TypedStorageAutoCompactionConfig{Enabled: true, AutoConsolidateRollupMinParts: -2}},
		{name: "neg_when_disabled", ac: TypedStorageAutoCompactionConfig{Enabled: false, IdleQuiesceDelayMillis: -1}},
	}
	for _, tc := range negCases {
		t.Run(tc.name, func(t *testing.T) {
			bad := baseNil.copy()
			acCopy := tc.ac
			bad.AutoCompaction = &acCopy
			if _, err := normalizeColumnStoreConfig("ac4_neg", &bad); err == nil {
				t.Fatalf("expected normalizeColumnStoreConfig to reject %s", tc.name)
			}
		})
	}

	// Setting AutoCompaction on a top-level disabled config must fail closed.
	disabledTop := &ColumnStoreConfig{
		Enabled:        false,
		AutoCompaction: &TypedStorageAutoCompactionConfig{Enabled: true},
	}
	if _, err := normalizeColumnStoreConfig("ac4_top_disabled", disabledTop); err == nil {
		t.Fatal("expected normalizeColumnStoreConfig to reject AutoCompaction when Enabled=false")
	}
}

func TestTypedColumnAutoConvergenceDisabledByDefaultNeverStarts(t *testing.T) {
	cases := []struct {
		name string
		ac   *TypedStorageAutoCompactionConfig
	}{
		{name: "nil_auto_compaction", ac: nil},
		{name: "explicitly_disabled", ac: &TypedStorageAutoCompactionConfig{Enabled: false, AdaptiveTargetRows: true, IdleTailMerge: true, AutoConsolidateRollups: true}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := ac2OpenDB(t, dir, true)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			cfg := ac4MixedColumnsConfig(&ColumnStoreConfig{
				Enabled:               true,
				CompressionPolicy:     TypedColumnTieredAutoCodec,
				AutoAggregateMetadata: true,
				AutoCompaction:        tc.ac,
			})
			col := ac2CreateCollection(t, mgr, "ac4_disabled_"+tc.name, cfg)

			if ctrl := lookupBackgroundColumnCompactionController(col); ctrl != nil {
				t.Fatalf("expected no background controller on open, got %+v", ctrl.Stats())
			}

			const batches = 6
			const rowsPerBatch = 128
			for b := 0; b < batches; b++ {
				ids, docs, _ := ac4MakeMixedDocs(b*rowsPerBatch, rowsPerBatch, int64(724010+b))
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch(%d): %v", b, err)
				}
			}
			time.Sleep(150 * time.Millisecond)

			if ctrl := lookupBackgroundColumnCompactionController(col); ctrl != nil {
				t.Fatalf("expected no background controller after writes, got %+v", ctrl.Stats())
			}
			parts, err := col.InspectTypedColumnPartMetadata(context.Background())
			if err != nil {
				t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
			}
			if len(parts) != batches {
				t.Fatalf("uncompacted parts=%d want exact %d", len(parts), batches)
			}
		})
	}
}

func TestTypedColumnAutoConvergenceEndToEndZeroManualIntervention(t *testing.T) {
	const (
		batches      = 12
		rowsPerBatch = 512
		totalRows    = batches * rowsPerBatch
	)

	cases := []struct {
		name               string
		useBuffered        bool
		adaptiveTargetRows bool
		targetMergedRows   int
		wantL1Parts        int
		expectTCMRRollup   bool
	}{
		{
			name:               "InsertBatch_MultiPartL1_WithTCMR",
			useBuffered:        false,
			adaptiveTargetRows: false,
			targetMergedRows:   2048, // 6144 rows -> 3 L1 parts + automatic TCMR rollup
			wantL1Parts:        3,
			expectTCMRRollup:   true,
		},
		{
			name:               "InsertBatch_DefaultPresetAdaptive",
			useBuffered:        false,
			adaptiveTargetRows: true,
			targetMergedRows:   0, // DefaultAutoConvergenceTypedStorageConfig adaptive tier -> 1 L1 part
			wantL1Parts:        1,
			expectTCMRRollup:   false,
		},
		{
			name:               "InsertBatchColumnarBuffered_MultiPartL1_WithTCMR",
			useBuffered:        true,
			adaptiveTargetRows: false,
			targetMergedRows:   2048,
			wantL1Parts:        3,
			expectTCMRRollup:   true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := ac2OpenDB(t, dir, true)
			closed := false
			defer func() {
				if !closed {
					_ = mgr.Close()
					_ = d.Close()
				}
			}()
			canDelete := rootpublication.StableRelativeNamespaceSupported()

			preset := DefaultAutoConvergenceTypedStorageConfig()
			preset.AutoCompaction.AdaptiveTargetRows = tc.adaptiveTargetRows
			preset.AutoCompaction.TargetMergedPartRows = tc.targetMergedRows
			preset.AutoCompaction.IdleQuiesceDelayMillis = 120
			preset.AutoCompaction.L0CompactThresholdParts = 4
			preset.AutoCompaction.AutoConsolidateRollupMinParts = 4
			if tc.useBuffered {
				preset.L0Buffer = &TypedColumnL0BufferConfig{
					Enabled:         true,
					WriteBufferRows: rowsPerBatch,
				}
			}

			colName := "ac4_e2e_" + strings.ToLower(tc.name)
			col := ac2CreateCollection(t, mgr, colName, ac4MixedColumnsConfig(preset))

			allIDs := make([][]byte, 0, totalRows)
			allDocs := make([][]byte, 0, totalRows)
			wantCounts := make(map[string]int64)
			for b := 0; b < batches; b++ {
				ids, docs, counts := ac4MakeMixedDocs(b*rowsPerBatch, rowsPerBatch, int64(724020+b))
				allIDs = append(allIDs, ids...)
				allDocs = append(allDocs, docs...)
				ac4MergeCountMaps(wantCounts, counts)
				if tc.useBuffered {
					if _, err := col.InsertBatchColumnarBuffered(ids, docs); err != nil {
						t.Fatalf("InsertBatchColumnarBuffered(%d): %v", b, err)
					}
				} else {
					if _, err := col.InsertBatch(ids, docs); err != nil {
						t.Fatalf("InsertBatch(%d): %v", b, err)
					}
				}
			}
			if tc.useBuffered {
				if _, err := col.FlushColumnarBuffer(); err != nil {
					t.Fatalf("FlushColumnarBuffer: %v", err)
				}
			}

			ctrl := lookupBackgroundColumnCompactionController(col)
			if ctrl == nil {
				t.Fatal("expected AutoCompaction background controller to be running automatically")
			}

			// Wait for autonomous convergence: L1 parts with AutoCodecProfile=="balanced",
			// no mergeable adjacent pairs remaining, consolidated TCMR rollup (when
			// multi-part L1), and completion of the GC pass.
			effectiveTarget := tc.targetMergedRows
			if tc.adaptiveTargetRows {
				effectiveTarget = AdaptiveTargetMergedPartRows(totalRows, tc.targetMergedRows)
			}
			partsConverged := func(parts []CompactedPartMetadataSummary) bool {
				if tc.expectTCMRRollup {
					if len(parts) < 2 || len(parts) >= batches {
						return false
					}
				} else if len(parts) != tc.wantL1Parts {
					return false
				}
				for i := 0; i+1 < len(parts); i++ {
					if parts[i].Rows+parts[i+1].Rows <= effectiveTarget {
						return false
					}
				}
				return true
			}
			deadline := time.Now().Add(20 * time.Second)
			for {
				parts, pErr := col.InspectTypedColumnPartMetadata(context.Background())
				profiles := ac2InspectPartAutoCodecProfiles(t, col)
				foundRollup, coveredParts, coveredRows := ac4InspectActiveRollupCoverage(t, col, "auto_count_by_collection")
				st := ctrl.Stats()

				allBalanced := len(profiles) == len(parts) && len(parts) > 0
				for _, prof := range profiles {
					if prof != typedcolumn.AutoCodecBalanced.String() {
						allBalanced = false
						break
					}
				}
				rollupOK := !tc.expectTCMRRollup || (foundRollup && coveredParts == uint64(len(parts)) && coveredRows == uint64(totalRows))
				gcOK := st.SegmentsDeleted >= batches && (!tc.adaptiveTargetRows || st.PendingSupersededRefs == 0)
				if !canDelete {
					gcOK = st.GCRuns > 0 && st.SegmentsDeleted == 0 && st.BytesReclaimed == 0
				}
				if pErr == nil && partsConverged(parts) && allBalanced && rollupOK && st.CompactionsPerformed >= 1 && st.RowsCompacted >= totalRows && gcOK {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("timed out waiting for autonomous convergence: parts=%d (rows=%v) profiles=%v rollup=(found=%v coveredParts=%d coveredRows=%d) stats=%+v",
						len(parts), func() []int {
							r := make([]int, len(parts))
							for i, p := range parts {
								r[i] = p.Rows
							}
							return r
						}(), profiles, foundRollup, coveredParts, coveredRows, st)
				}
				time.Sleep(40 * time.Millisecond)
			}

			// Allow any in-flight runCycle that already published on-disk state to
			// finish recordCycle() before checking zero post-convergence spinning.
			stConverged := ctrl.Stats()
			settleDeadline := time.Now().Add(3 * time.Second)
			for {
				time.Sleep(300 * time.Millisecond)
				stNext := ctrl.Stats()
				if stNext.CompactionsPerformed == stConverged.CompactionsPerformed &&
					stNext.RollupConsolidations == stConverged.RollupConsolidations {
					stConverged = stNext
					break
				}
				if time.Now().After(settleDeadline) {
					t.Fatalf("controller did not settle after convergence: before=%+v after=%+v", stConverged, stNext)
				}
				stConverged = stNext
			}
			// Verify zero post-convergence spinning across multiple poll cycles.
			time.Sleep(600 * time.Millisecond)
			stAfterIdle := ctrl.Stats()
			if stAfterIdle.CompactionsPerformed != stConverged.CompactionsPerformed ||
				stAfterIdle.RollupConsolidations != stConverged.RollupConsolidations {
				t.Fatalf("post-convergence spinning detected: before=%+v after=%+v", stConverged, stAfterIdle)
			}

			// 1 & 2. Verify L1 part counts, AutoCodecProfile=="balanced", and mixed per-column codecs.
			parts, err := col.InspectTypedColumnPartMetadata(context.Background())
			if err != nil {
				t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
			}
			if !partsConverged(parts) {
				t.Fatalf("L1 parts=%d not converged (effectiveTarget=%d)", len(parts), effectiveTarget)
			}
			var gotRows int
			for _, p := range parts {
				gotRows += p.Rows
				if got := p.ColumnCodecs["minlz_val"]; got != typedcolumn.CompressionMinLZ {
					t.Fatalf("L1 gen=%d minlz_val codec=%s want minlz", p.Generation, got)
				}
				if got := p.ColumnCodecs["collection"]; got != typedcolumn.CompressionZSTD {
					t.Fatalf("L1 gen=%d collection codec=%s want zstd", p.Generation, got)
				}
				if got := p.ColumnCodecs["text"]; got != typedcolumn.CompressionZSTD && got != typedcolumn.CompressionMinLZ {
					t.Fatalf("L1 gen=%d text codec=%s want zstd or minlz", p.Generation, got)
				}
				if got := p.ColumnCodecs["entropy_blob"]; got != typedcolumn.CompressionNone {
					t.Fatalf("L1 gen=%d entropy_blob codec=%s want none", p.Generation, got)
				}
			}
			if gotRows != totalRows {
				t.Fatalf("converged rows=%d want %d", gotRows, totalRows)
			}

			// 3. Verify reclamation only with exact namespace authority.
			if canDelete && stAfterIdle.SegmentsDeleted < batches {
				t.Fatalf("expected eager GC to reclaim superseded L0 .tca segments (>= %d), stats=%+v", batches, stAfterIdle)
			}
			if !canDelete && (stAfterIdle.SegmentsDeleted != 0 || stAfterIdle.BytesReclaimed != 0) {
				t.Fatalf("unexpected reclamation without namespace authority: %+v", stAfterIdle)
			}
			if tc.adaptiveTargetRows || !canDelete {
				gcDry, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
					DryRun:         true,
					SegmentDetails: true,
				})
				if err != nil {
					t.Fatalf("ColumnAssetGC(DryRun): %v", err)
				}
				if !canDelete && gcDry.SegmentsEligible == 0 {
					t.Fatalf("expected superseded segments to remain on disk: %+v", gcDry)
				}
				if canDelete && gcDry.SegmentsEligible != 0 {
					t.Fatalf("expected 0 unreferenced reclaimable segments after eager GC, got %d (stats=%+v)", gcDry.SegmentsEligible, gcDry)
				}
			}

			// 4. Clean close + reopen + cold rollup query (seg_misses == 1) + point/scan parity.
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("d.Close: %v", err)
			}

			closed = true
			d2, mgr2 := ac2OpenDB(t, dir, false)
			defer func() {
				_ = mgr2.Close()
				_ = d2.Close()
			}()
			col2, err := mgr2.OpenCollection(colName)
			if err != nil {
				t.Fatalf("reopen OpenCollection: %v", err)
			}

			coldAgg, err := col2.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
				Kind:                  ColumnPhysicalQueryGroupCount,
				GroupColumn:           "collection",
				AggregateMetadataName: "auto_count_by_collection",
			})
			if err != nil {
				t.Fatalf("cold RunColumnPhysicalQuery(auto_count_by_collection): %v", err)
			}
			if coldAgg.Diagnostics.StorageSource != ColumnPhysicalQueryStorageSourceAggregateMetadata {
				t.Fatalf("StorageSource=%q want %q", coldAgg.Diagnostics.StorageSource, ColumnPhysicalQueryStorageSourceAggregateMetadata)
			}
			if coldAgg.Diagnostics.MetadataHits != 1 || coldAgg.Diagnostics.SegmentFileCacheMisses != 1 {
				t.Fatalf("cold rollup query expected MetadataHits=1 and SegmentFileCacheMisses=1, got diag=%+v", coldAgg.Diagnostics)
			}
			ac4VerifyGroupCountResult(t, coldAgg, wantCounts)

			// Point Get parity after reopen.
			for _, idx := range []int{0, 1, totalRows / 3, totalRows / 2, totalRows - 1} {
				got, err := col2.Get(allIDs[idx])
				if err != nil {
					t.Fatalf("reopen Get(idx=%d): %v", idx, err)
				}
				assertJSONEqualSemanticStream(t, allIDs[idx], got, allDocs[idx])
			}

			// Direct physical scan + metadata aggregate parity after reopen.
			metaAgg, err := col2.QueryColumnMetadataAggregates(context.Background(), []ColumnMetadataAggSpec{
				{Op: ColumnMetadataAggCountStar},
				{Op: ColumnMetadataAggMin, Column: "time_us"},
				{Op: ColumnMetadataAggMax, Column: "time_us"},
			})
			if err != nil {
				t.Fatalf("reopen QueryColumnMetadataAggregates: %v", err)
			}
			wantMinTS := int64(1736000000000000)
			wantMaxTS := int64(1736000000000000) + int64(totalRows-1)*1000
			if len(metaAgg.Values) != 3 ||
				metaAgg.Values[0].Int64 != int64(totalRows) ||
				metaAgg.Values[1].Int64 != wantMinTS ||
				metaAgg.Values[2].Int64 != wantMaxTS {
				t.Fatalf("reopen metadata aggregates mismatch: %+v (want count=%d min=%d max=%d)", metaAgg.Values, totalRows, wantMinTS, wantMaxTS)
			}
			directScan, err := col2.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
				Kind:        ColumnPhysicalQueryGroupCount,
				GroupColumn: "collection",
			})
			if err != nil {
				t.Fatalf("reopen direct column scan: %v", err)
			}
			ac4VerifyGroupCountResult(t, directScan, wantCounts)

			// Verify reopen auto-compaction controller does not spin on already-converged parts.
			ctrl2 := lookupBackgroundColumnCompactionController(col2)
			if ctrl2 == nil {
				t.Fatal("expected AutoCompaction controller to be active on reopen")
			}
			time.Sleep(600 * time.Millisecond)
			if st2 := ctrl2.Stats(); st2.CompactionsPerformed != 0 || st2.RollupConsolidations != 0 {
				t.Fatalf("reopened already-converged collection should not spin, got stats=%+v", st2)
			}
		})
	}
}

func TestTypedColumnAutoConvergenceReopenResumesWithoutWrites(t *testing.T) {
	dir := t.TempDir()
	const (
		batches      = 6
		rowsPerBatch = 512
		totalRows    = batches * rowsPerBatch
	)

	// Configure a long IdleQuiesceDelayMillis and high L0CompactThresholdParts so
	// L0 batches remain uncompacted before close, then verify that reopening the
	// collection with zero new writes immediately resumes convergence (because
	// IsWriteActive is false on fresh open).
	preset := DefaultAutoConvergenceTypedStorageConfig()
	preset.AutoCompaction.AdaptiveTargetRows = false
	preset.AutoCompaction.TargetMergedPartRows = 1024 // 3072 rows -> 3 L1 parts + TCMR rollup
	preset.AutoCompaction.L0CompactThresholdParts = 100
	preset.AutoCompaction.IdleQuiesceDelayMillis = 60_000
	preset.AutoCompaction.AutoConsolidateRollupMinParts = 100

	d, mgr := ac2OpenDB(t, dir, true)
	col := ac2CreateCollection(t, mgr, "ac4_reopen_resume", ac4MixedColumnsConfig(preset))

	wantCounts := make(map[string]int64)
	var sampleID, sampleDoc []byte
	for b := 0; b < batches; b++ {
		ids, docs, counts := ac4MakeMixedDocs(b*rowsPerBatch, rowsPerBatch, int64(724040+b))
		ac4MergeCountMaps(wantCounts, counts)
		if b == 3 {
			sampleID = slices.Clone(ids[17])
			sampleDoc = slices.Clone(docs[17])
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", b, err)
		}
	}

	// Confirm all 6 L0 parts are still uncompacted and stamped AutoCodecSpeed before close.
	preProfiles := ac2InspectPartAutoCodecProfiles(t, col)
	if len(preProfiles) != batches {
		t.Fatalf("pre-close parts=%d want %d", len(preProfiles), batches)
	}
	for gen, prof := range preProfiles {
		if prof != typedcolumn.AutoCodecSpeed.String() {
			t.Fatalf("pre-close gen=%d profile=%q want %q", gen, prof, typedcolumn.AutoCodecSpeed.String())
		}
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	// Read-only open must NEVER start a background compaction controller.
	roDB, err := backenddb.Open(backenddb.Options{Dir: dir, ReadOnly: true, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("backenddb.Open(ReadOnly): %v", err)
	}
	roMgr := NewCollectionManager(roDB)
	roCol, err := roMgr.OpenCollection("ac4_reopen_resume")
	if err != nil {
		_ = roMgr.Close()
		_ = roDB.Close()
		t.Fatalf("read-only OpenCollection: %v", err)
	}
	if ctrl := lookupBackgroundColumnCompactionController(roCol); ctrl != nil {
		_ = roMgr.Close()
		_ = roDB.Close()
		t.Fatalf("read-only open must not start auto-compaction controller, got %+v", ctrl.Stats())
	}
	_ = roMgr.Close()
	_ = roDB.Close()

	// Writable reopen with ZERO new writes must automatically start convergence
	// and merge the 6 L0 parts into 3 balanced L1 parts + 1 TCMR rollup.
	d2, mgr2 := ac2OpenDB(t, dir, false)
	defer func() {
		_ = mgr2.Close()
		_ = d2.Close()
	}()
	col2, err := mgr2.OpenCollection("ac4_reopen_resume")
	if err != nil {
		t.Fatalf("writable reopen OpenCollection: %v", err)
	}
	ctrl2 := lookupBackgroundColumnCompactionController(col2)
	if ctrl2 == nil {
		t.Fatal("expected AutoCompaction controller to start automatically on writable reopen")
	}

	ac4WaitUntil(t, 20*time.Second, "reopen convergence without new writes", func() bool {
		parts, err := col2.InspectTypedColumnPartMetadata(context.Background())
		if err != nil || len(parts) != 3 {
			return false
		}
		profiles := ac2InspectPartAutoCodecProfiles(t, col2)
		if len(profiles) != 3 {
			return false
		}
		for _, prof := range profiles {
			if prof != typedcolumn.AutoCodecBalanced.String() {
				return false
			}
		}
		found, coveredParts, coveredRows := ac4InspectActiveRollupCoverage(t, col2, "auto_count_by_collection")
		return found && coveredParts == 3 && coveredRows == uint64(totalRows) && ctrl2.Stats().PendingSupersededRefs == 0
	})

	coldAgg, err := col2.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:                  ColumnPhysicalQueryGroupCount,
		GroupColumn:           "collection",
		AggregateMetadataName: "auto_count_by_collection",
	})
	if err != nil {
		t.Fatalf("reopen cold aggregate query: %v", err)
	}
	if coldAgg.Diagnostics.MetadataHits != 1 || coldAgg.Diagnostics.SegmentFileCacheMisses != 1 {
		t.Fatalf("reopen cold rollup diag=%+v want MetadataHits=1 SegmentFileCacheMisses=1", coldAgg.Diagnostics)
	}
	ac4VerifyGroupCountResult(t, coldAgg, wantCounts)

	gotDoc, err := col2.Get(sampleID)
	if err != nil {
		t.Fatalf("reopen Get(sampleID): %v", err)
	}
	assertJSONEqualSemanticStream(t, sampleID, gotDoc, sampleDoc)
}

func TestTypedColumnAutoConvergenceMultiHandleAndDropRenameRaceClean(t *testing.T) {
	t.Run("SiblingHandlesSingleControllerAndCollectionManagerDropRename", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := ac2OpenDB(t, dir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		preset := DefaultAutoConvergenceTypedStorageConfig()
		preset.AutoCompaction.IdleQuiesceDelayMillis = 80
		preset.AutoCompaction.L0CompactThresholdParts = 4

		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "ac4_multi",
			Options: CollectionOptions{
				ColumnStore: ac4MixedColumnsConfig(preset),
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}

		// Open two sibling handles concurrently to stress LoadOrStore single-controller startup.
		var wg sync.WaitGroup
		handles := make([]*Collection, 2)
		errs := make([]error, 2)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				h, err := mgr.OpenCollection("ac4_multi")
				handles[idx] = h
				errs[idx] = err
			}(i)
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("OpenCollection(%d): %v", i, err)
			}
		}

		ctrlA := lookupBackgroundColumnCompactionController(handles[0])
		ctrlB := lookupBackgroundColumnCompactionController(handles[1])
		if ctrlA == nil || ctrlA != ctrlB {
			t.Fatalf("expected single shared controller across sibling handles, got ctrlA=%p ctrlB=%p", ctrlA, ctrlB)
		}

		// Concurrent writes from both sibling handles under -race.
		var writeErrs sync.Map
		for h := 0; h < 2; h++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for b := 0; b < 4; b++ {
					start := (worker*4 + b) * 128
					ids, docs, _ := ac4MakeMixedDocs(start, 128, int64(724060+worker*10+b))
					if _, err := handles[worker].InsertBatch(ids, docs); err != nil {
						writeErrs.Store(worker*10+b, err)
						return
					}
				}
			}(h)
		}
		wg.Wait()
		writeErrs.Range(func(k, v any) bool {
			t.Fatalf("concurrent write %v failed: %v", k, v)
			return false
		})

		if ctrlNow := lookupBackgroundColumnCompactionController(handles[0]); ctrlNow != ctrlA {
			t.Fatalf("controller changed unexpectedly during sibling writes: %p -> %p", ctrlA, ctrlNow)
		}

		// Rename of a typed-storage collection fails closed with ErrRenameCollectionUnsupported
		// without tearing down the live controller.
		if err := mgr.RenameCollection("ac4_multi", "ac4_multi_renamed", false); !errors.Is(err, ErrRenameCollectionUnsupported) {
			t.Fatalf("RenameCollection(typed-storage) err=%v want ErrRenameCollectionUnsupported", err)
		}
		if !ctrlA.Stats().Running {
			t.Fatal("failed rename must leave live controller running")
		}

		// DropCollection cleanly retires the background controller under -race.
		dropped, err := mgr.DropCollection("ac4_multi")
		if err != nil || !dropped {
			t.Fatalf("DropCollection: dropped=%v err=%v", dropped, err)
		}
		if ctrlA.Stats().Running {
			t.Fatal("expected controller to be stopped after DropCollection")
		}
		if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: "ac4_multi"}); loaded {
			t.Fatal("expected typedColumnBgWorkers entry to be removed after DropCollection")
		}

		// RenameCollection with dropTarget=true overwriting a typed-storage target
		// must cleanly retire the target's background controller without leaking.
		targetCol := ac2CreateCollection(t, mgr, "ac4_rename_target", ac4MixedColumnsConfig(preset))
		targetCtrl := lookupBackgroundColumnCompactionController(targetCol)
		if targetCtrl == nil || !targetCtrl.Stats().Running {
			t.Fatal("expected active controller on rename target collection")
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "ac4_plain_src"}); err != nil {
			t.Fatalf("CreateCollection(ac4_plain_src): %v", err)
		}
		if err := mgr.RenameCollection("ac4_plain_src", "ac4_rename_target", true); err != nil {
			t.Fatalf("RenameCollection(dropTarget=true): %v", err)
		}
		if targetCtrl.Stats().Running {
			t.Fatal("expected overwritten target controller to stop on RenameCollection(dropTarget=true)")
		}
		if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: "ac4_rename_target"}); loaded {
			t.Fatal("expected overwritten target worker entry to be removed on RenameCollection")
		}

		// Creating & writing a new typed-storage collection under a fresh name
		// starts a clean controller without leaking any old entries.
		newCol := ac2CreateCollection(t, mgr, "ac4_recreated", ac4MixedColumnsConfig(preset))
		ids, docs, _ := ac4MakeMixedDocs(0, 128, 724099)
		if _, err := newCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(ac4_recreated): %v", err)
		}
		newCtrl := lookupBackgroundColumnCompactionController(newCol)
		if newCtrl == nil || !newCtrl.Stats().Running || newCtrl == ctrlA || newCtrl == targetCtrl {
			t.Fatalf("expected fresh running controller for ac4_recreated, got %p", newCtrl)
		}
	})

	t.Run("NativeJSONManagerDropAndRenameRetireControllers", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open treedb: %v", err)
		}
		defer func() { _ = owner.Close() }()
		d, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(d)
		if mgr.nativeJSON == nil {
			t.Fatal("expected nativeJSON manager to be active on ProfileDurable")
		}
		defer func() { _ = mgr.Close() }()
		nm := mgr.nativeJSON
		if _, err := nm.CreateCollection(CollectionMeta{Name: "native_drop_col"}); err != nil {
			t.Fatalf("CreateCollection(native_drop_col): %v", err)
		}
		if _, err := nm.CreateCollection(CollectionMeta{Name: "native_src_col"}); err != nil {
			t.Fatalf("CreateCollection(native_src_col): %v", err)
		}
		if _, err := nm.CreateCollection(CollectionMeta{Name: "native_dst_col"}); err != nil {
			t.Fatalf("CreateCollection(native_dst_col): %v", err)
		}

		startSyntheticWorker := func(name string) *BackgroundColumnCompactionController {
			key := typedColumnL0BufferKey{db: d, name: name}
			workerCtx, cancel := context.WithCancel(context.Background())
			ctrl := &BackgroundColumnCompactionController{
				workerKey:    key,
				hasWorkerKey: true,
				cfg: BackgroundColumnCompactionConfig{
					PollInterval: 50 * time.Millisecond,
				},
				ctx:     workerCtx,
				cancel:  cancel,
				wakeCh:  make(chan struct{}, 1),
				doneCh:  make(chan struct{}),
				running: true,
			}
			typedColumnBgWorkers.Store(key, ctrl)
			ctrl.startWithDBCloseHook(d)
			return ctrl
		}

		dropCtrl := startSyntheticWorker("native_drop_col")
		dropped, err := nm.DropCollection("native_drop_col")
		if err != nil || !dropped {
			t.Fatalf("NativeJSONManager.DropCollection: dropped=%v err=%v", dropped, err)
		}
		if dropCtrl.Stats().Running {
			t.Fatal("expected NativeJSONManager.DropCollection to stop controller")
		}
		if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: "native_drop_col"}); loaded {
			t.Fatal("expected NativeJSONManager.DropCollection to remove worker entry")
		}

		srcCtrl := startSyntheticWorker("native_src_col")
		dstCtrl := startSyntheticWorker("native_dst_col")
		if err := nm.RenameCollection("native_src_col", "native_dst_col", true); err != nil {
			t.Fatalf("NativeJSONManager.RenameCollection(dropTarget=true): %v", err)
		}
		if srcCtrl.Stats().Running || dstCtrl.Stats().Running {
			t.Fatalf("expected NativeJSONManager.RenameCollection to stop both from/to controllers (src=%v dst=%v)", srcCtrl.Stats().Running, dstCtrl.Stats().Running)
		}
		if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: "native_src_col"}); loaded {
			t.Fatal("expected NativeJSONManager.RenameCollection to remove source worker entry")
		}
		if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: "native_dst_col"}); loaded {
			t.Fatal("expected NativeJSONManager.RenameCollection to remove target worker entry")
		}
	})
}

func ac4CreateCollectionOnly(t *testing.T, mgr *CollectionManager, name string, cfg *ColumnStoreConfig) {
	t.Helper()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			ColumnStore: cfg,
		},
	}); err != nil {
		t.Fatalf("CreateCollection(%s): %v", name, err)
	}
}

func TestTypedColumnAutoConvergenceOpenDropRecreateRaceFenced(t *testing.T) {
	t.Run("DeterministicDropAndRecreate_CollectionManager", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := ac2OpenDB(t, dir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		const colName = "ac4_fence_drop"
		cfg1 := ac4MixedColumnsConfig(DefaultAutoConvergenceTypedStorageConfig())
		cfg1.AutoCompaction = &TypedStorageAutoCompactionConfig{
			Enabled:                true,
			AdaptiveTargetRows:     false,
			TargetMergedPartRows:   4096,
			IdleQuiesceDelayMillis: 120,
			IdleTailMerge:          true,
			AutoConsolidateRollups: true,
		}
		oldHandle := ac2CreateCollection(t, mgr, colName, cfg1)
		ctrl1 := lookupBackgroundColumnCompactionController(oldHandle)
		if ctrl1 == nil {
			t.Fatal("expected initial AutoCompaction controller to be running")
		}
		if ctrl1.cfg.TargetMergedPartRows != 4096 || ctrl1.cfg.IdleQuiesceDelay != 120*time.Millisecond {
			t.Fatalf("unexpected initial controller cfg: target=%d quiesce=%v", ctrl1.cfg.TargetMergedPartRows, ctrl1.cfg.IdleQuiesceDelay)
		}

		dropped, err := mgr.DropCollection(colName)
		if err != nil || !dropped {
			t.Fatalf("DropCollection(%s): dropped=%v err=%v", colName, dropped, err)
		}
		if ctrl1.Stats().Running {
			t.Fatal("expected DropCollection to stop initial controller")
		}
		if got := lookupBackgroundColumnCompactionController(oldHandle); got != nil {
			t.Fatalf("expected no worker after DropCollection, got %+v", got.Stats())
		}

		// Stale handle resuming after DropCollection must NOT install a zombie worker.
		if oldHandle.ensureAutoCompactionStarted() {
			t.Fatal("stale handle ensureAutoCompactionStarted() must return false after DropCollection")
		}
		if oldHandle.ensureAutoCompactionStartedAndTrigger() {
			t.Fatal("stale handle ensureAutoCompactionStartedAndTrigger() must return false after DropCollection")
		}
		unlock := oldHandle.lockCollectionSchemaRead()
		startedLocked := oldHandle.ensureAutoCompactionStartedSchemaLocked()
		unlock()
		if startedLocked {
			t.Fatal("stale handle ensureAutoCompactionStartedSchemaLocked() must return false after DropCollection")
		}
		if got := lookupBackgroundColumnCompactionController(oldHandle); got != nil {
			t.Fatalf("stale handle installed zombie worker after DropCollection: %+v", got.Stats())
		}

		// Recreate the same collection name with a distinct AutoCompaction config
		// (without opening yet); the old handle must still be fenced out so it
		// cannot block the replacement config.
		cfg2 := ac4MixedColumnsConfig(DefaultAutoConvergenceTypedStorageConfig())
		cfg2.AutoCompaction = &TypedStorageAutoCompactionConfig{
			Enabled:                true,
			AdaptiveTargetRows:     false,
			TargetMergedPartRows:   12288,
			IdleQuiesceDelayMillis: 450,
			IdleTailMerge:          true,
			AutoConsolidateRollups: true,
		}
		ac4CreateCollectionOnly(t, mgr, colName, cfg2)

		if oldHandle.ensureAutoCompactionStarted() {
			t.Fatal("stale handle must remain fenced after recreate")
		}
		// Simulate an OpenCollection handle that captured pre-drop namespaceEpoch
		// before writeDomain creation, even if its writeDomain were non-dropped.
		staleEpochHandle := &Collection{
			db:                   d,
			manager:              mgr,
			writeDomain:          mgr.writeDomainForCollection(colName),
			name:                 colName,
			openedNamespaceEpoch: oldHandle.openedNamespaceEpoch,
			hasNamespaceEpoch:    true,
		}
		oldMeta := oldHandle.Meta()
		staleEpochHandle.setMetaPtr(&oldMeta)
		if staleEpochHandle.ensureAutoCompactionStarted() {
			t.Fatal("pre-drop namespaceEpoch handle must not register after drop+recreate")
		}
		if got := lookupBackgroundColumnCompactionController(oldHandle); got != nil {
			t.Fatalf("stale handles must not register worker before new open, got %+v", got.Stats())
		}

		// Opening the recreated collection installs a controller with the new config.
		newHandle, err := mgr.OpenCollection(colName)
		if err != nil {
			t.Fatalf("OpenCollection(%s) after recreate: %v", colName, err)
		}
		ctrl2 := lookupBackgroundColumnCompactionController(newHandle)
		if ctrl2 == nil {
			t.Fatal("expected recreated collection to register a fresh controller")
		}
		if ctrl2 == ctrl1 {
			t.Fatal("expected recreated collection to register a distinct controller instance")
		}
		if ctrl2.cfg.TargetMergedPartRows != 12288 || ctrl2.cfg.IdleQuiesceDelay != 450*time.Millisecond {
			t.Fatalf("recreated controller picked stale config: target=%d quiesce=%v want 12288/450ms", ctrl2.cfg.TargetMergedPartRows, ctrl2.cfg.IdleQuiesceDelay)
		}

		// Drop again and recreate with AutoCompaction disabled: neither stale
		// handle may start a worker.
		dropped, err = mgr.DropCollection(colName)
		if err != nil || !dropped {
			t.Fatalf("second DropCollection(%s): dropped=%v err=%v", colName, dropped, err)
		}
		cfgDisabled := ac4MixedColumnsConfig(DefaultAutoConvergenceTypedStorageConfig())
		cfgDisabled.AutoCompaction = nil
		ac4CreateCollectionOnly(t, mgr, colName, cfgDisabled)
		if newHandle.ensureAutoCompactionStarted() || oldHandle.ensureAutoCompactionStarted() {
			t.Fatal("stale handles must not start worker after recreate with AutoCompaction disabled")
		}
		if _, err := mgr.OpenCollection(colName); err != nil {
			t.Fatalf("OpenCollection(%s) disabled recreate: %v", colName, err)
		}
		if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: colName}); loaded {
			t.Fatal("expected no worker when recreated collection disables AutoCompaction")
		}
	})

	t.Run("DeterministicRenameTargetOverwrite_CollectionManager", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := ac2OpenDB(t, dir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		const (
			srcName = "ac4_fence_rename_src"
			dstName = "ac4_fence_rename_dst"
		)
		cfgDst := ac4MixedColumnsConfig(DefaultAutoConvergenceTypedStorageConfig())
		oldDst := ac2CreateCollection(t, mgr, dstName, cfgDst)
		ctrlDst := lookupBackgroundColumnCompactionController(oldDst)
		if ctrlDst == nil {
			t.Fatal("expected controller on rename target before overwrite")
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: srcName}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", srcName, err)
		}
		if err := mgr.RenameCollection(srcName, dstName, true); err != nil {
			t.Fatalf("RenameCollection(%s -> %s, dropTarget=true): %v", srcName, dstName, err)
		}
		if ctrlDst.Stats().Running {
			t.Fatal("expected RenameCollection(dropTarget=true) to stop overwritten target controller")
		}
		if oldDst.ensureAutoCompactionStarted() {
			t.Fatal("overwritten rename target handle must not re-register controller")
		}
		if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: dstName}); loaded {
			t.Fatal("expected no worker on overwritten rename target")
		}
	})

	t.Run("DeterministicDropAndRename_NativeJSONManager", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open treedb: %v", err)
		}
		defer func() { _ = owner.Close() }()
		d, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(d)
		if mgr.nativeJSON == nil {
			t.Fatal("expected nativeJSON manager to be active on ProfileDurable")
		}
		defer func() { _ = mgr.Close() }()
		nm := mgr.nativeJSON

		const (
			dropName = "native_fence_drop"
			srcName  = "native_fence_src"
			dstName  = "native_fence_dst"
		)
		for _, name := range []string{dropName, srcName, dstName} {
			if _, err := nm.CreateCollection(CollectionMeta{Name: name}); err != nil {
				t.Fatalf("CreateCollection(%s): %v", name, err)
			}
		}

		makePreTeardownHandle := func(name string) (*Collection, uint64) {
			coord := collectionSchemaCoordinatorForDBCollection(d, name)
			epoch := coord.namespaceEpoch.Load()
			normCfg, err := normalizeColumnStoreConfig(name, ac4MixedColumnsConfig(DefaultAutoConvergenceTypedStorageConfig()))
			if err != nil {
				t.Fatalf("normalize config(%s): %v", name, err)
			}
			meta := CollectionMeta{Name: name}
			meta.Options.ColumnStore = normCfg
			h := &Collection{
				db:                   d,
				manager:              mgr,
				name:                 name,
				openedNamespaceEpoch: epoch,
				hasNamespaceEpoch:    true,
			}
			h.setMetaPtr(&meta)
			return h, epoch
		}

		staleDrop, dropEpochBefore := makePreTeardownHandle(dropName)
		dropped, err := nm.DropCollection(dropName)
		if err != nil || !dropped {
			t.Fatalf("NativeJSONManager.DropCollection(%s): dropped=%v err=%v", dropName, dropped, err)
		}
		if got := collectionSchemaCoordinatorForDBCollection(d, dropName).namespaceEpoch.Load(); got <= dropEpochBefore {
			t.Fatalf("expected NativeJSONManager.DropCollection to advance namespaceEpoch (%d -> %d)", dropEpochBefore, got)
		}
		if staleDrop.ensureAutoCompactionStarted() {
			t.Fatal("stale handle must not register after NativeJSONManager.DropCollection")
		}
		if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: dropName}); loaded {
			t.Fatal("expected no worker after NativeJSONManager.DropCollection")
		}

		staleSrc, srcEpochBefore := makePreTeardownHandle(srcName)
		staleDst, dstEpochBefore := makePreTeardownHandle(dstName)
		if err := nm.RenameCollection(srcName, dstName, true); err != nil {
			t.Fatalf("NativeJSONManager.RenameCollection(%s -> %s, dropTarget=true): %v", srcName, dstName, err)
		}
		if got := collectionSchemaCoordinatorForDBCollection(d, srcName).namespaceEpoch.Load(); got <= srcEpochBefore {
			t.Fatalf("expected NativeJSONManager.RenameCollection to advance src namespaceEpoch (%d -> %d)", srcEpochBefore, got)
		}
		if got := collectionSchemaCoordinatorForDBCollection(d, dstName).namespaceEpoch.Load(); got <= dstEpochBefore {
			t.Fatalf("expected NativeJSONManager.RenameCollection to advance dst namespaceEpoch (%d -> %d)", dstEpochBefore, got)
		}
		if staleSrc.ensureAutoCompactionStarted() || staleDst.ensureAutoCompactionStarted() {
			t.Fatal("stale handles must not register after NativeJSONManager.RenameCollection")
		}
		if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: srcName}); loaded {
			t.Fatal("expected no worker on renamed source")
		}
		if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: dstName}); loaded {
			t.Fatal("expected no worker on overwritten target")
		}
	})

	t.Run("ConcurrentOpenDropRecreateStress", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := ac2OpenDB(t, dir, true)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		const colName = "ac4_fence_stress"
		stopCh := make(chan struct{})
		var wg sync.WaitGroup

		// 3 concurrent openers continuously race OpenCollection + explicit
		// ensureAutoCompactionStarted calls on previously obtained handles.
		for r := 0; r < 3; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var staleHandles []*Collection
				for {
					select {
					case <-stopCh:
						return
					default:
					}
					if col, err := mgr.OpenCollection(colName); err == nil && col != nil {
						col.ensureAutoCompactionStarted()
						if len(staleHandles) < 4 {
							staleHandles = append(staleHandles, col)
						} else {
							staleHandles[0] = col
						}
					}
					for _, h := range staleHandles {
						h.ensureAutoCompactionStarted()
					}
				}
			}()
		}

		// DDL mutator cycles Create -> Drop across distinct AutoCompaction configs
		// and disabled AutoCompaction.
		for iter := 0; iter < 30; iter++ {
			cfg := ac4MixedColumnsConfig(DefaultAutoConvergenceTypedStorageConfig())
			switch iter % 3 {
			case 0:
				cfg.AutoCompaction = &TypedStorageAutoCompactionConfig{
					Enabled:                true,
					AdaptiveTargetRows:     false,
					TargetMergedPartRows:   4096 + iter*64,
					IdleQuiesceDelayMillis: 150,
				}
			case 1:
				cfg.AutoCompaction = nil
			case 2:
				cfg.AutoCompaction = &TypedStorageAutoCompactionConfig{
					Enabled:                true,
					AdaptiveTargetRows:     true,
					IdleTailMerge:          true,
					AutoConsolidateRollups: true,
				}
			}
			ac4CreateCollectionOnly(t, mgr, colName, cfg)
			if col, err := mgr.OpenCollection(colName); err == nil && col != nil {
				_ = col.ensureAutoCompactionStarted()
			}
			if _, err := mgr.DropCollection(colName); err != nil {
				t.Fatalf("iter %d DropCollection: %v", iter, err)
			}
		}

		close(stopCh)
		wg.Wait()

		// Final drop guarantees zero leaked/orphan controllers remain.
		if _, err := mgr.DropCollection(colName); err != nil {
			t.Fatalf("final DropCollection: %v", err)
		}
		if raw, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: colName}); loaded {
			t.Fatalf("orphan background controller leaked in typedColumnBgWorkers: %+v", raw.(*BackgroundColumnCompactionController).Stats())
		}

		// Verify recreating after the stress loop cleanly installs the new config.
		finalCfg := ac4MixedColumnsConfig(DefaultAutoConvergenceTypedStorageConfig())
		finalCfg.AutoCompaction = &TypedStorageAutoCompactionConfig{
			Enabled:                true,
			AdaptiveTargetRows:     false,
			TargetMergedPartRows:   16384,
			IdleQuiesceDelayMillis: 777,
		}
		finalHandle := ac2CreateCollection(t, mgr, colName, finalCfg)
		finalCtrl := lookupBackgroundColumnCompactionController(finalHandle)
		if finalCtrl == nil {
			t.Fatal("expected controller after final recreate")
		}
		if finalCtrl.cfg.TargetMergedPartRows != 16384 || finalCtrl.cfg.IdleQuiesceDelay != 777*time.Millisecond {
			t.Fatalf("final controller has wrong config: target=%d quiesce=%v want 16384/777ms", finalCtrl.cfg.TargetMergedPartRows, finalCtrl.cfg.IdleQuiesceDelay)
		}
	})
}

func TestTypedColumnAutoConvergenceManagerCloseFencesStartup(t *testing.T) {
	t.Run("DeterministicAfterManagerClose", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := ac2OpenDB(t, dir, true)
		defer func() { _ = d.Close() }()

		const colName = "ac4_mgr_close_det"
		cfg := ac4MixedColumnsConfig(DefaultAutoConvergenceTypedStorageConfig())
		col := ac2CreateCollection(t, mgr, colName, cfg)
		ctrl := lookupBackgroundColumnCompactionController(col)
		if ctrl == nil {
			t.Fatal("expected initial AutoCompaction controller to be running")
		}

		// Close ONLY the CollectionManager while keeping the backend DB open.
		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		if ctrl.Stats().Running {
			t.Fatal("expected mgr.Close to stop AutoCompaction controller")
		}
		if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: colName}); loaded {
			t.Fatal("expected mgr.Close to remove worker from typedColumnBgWorkers")
		}

		// Stale handle from the closed manager must NOT install a worker even
		// though the backend DB is still open.
		if col.ensureAutoCompactionStarted() {
			t.Fatal("closed manager handle ensureAutoCompactionStarted() must return false")
		}
		if col.ensureAutoCompactionStartedAndTrigger() {
			t.Fatal("closed manager handle ensureAutoCompactionStartedAndTrigger() must return false")
		}
		unlock := col.lockCollectionSchemaRead()
		startedLocked := col.ensureAutoCompactionStartedSchemaLocked()
		unlock()
		if startedLocked {
			t.Fatal("closed manager handle ensureAutoCompactionStartedSchemaLocked() must return false")
		}
		if raw, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: colName}); loaded {
			t.Fatalf("closed manager handle leaked worker into typedColumnBgWorkers: %+v", raw.(*BackgroundColumnCompactionController).Stats())
		}

		// A fresh manager on the still-open backend DB can still open and run cleanly.
		mgr2 := NewCollectionManager(d)
		defer func() { _ = mgr2.Close() }()
		col2, err := mgr2.OpenCollection(colName)
		if err != nil {
			t.Fatalf("mgr2.OpenCollection: %v", err)
		}
		if lookupBackgroundColumnCompactionController(col2) == nil {
			t.Fatal("expected fresh manager to start AutoCompaction controller on still-open DB")
		}
	})

	t.Run("ConcurrentOpenAndInsertVsManagerCloseStress", func(t *testing.T) {
		dir := t.TempDir()
		d, initMgr := ac2OpenDB(t, dir, true)
		defer func() { _ = d.Close() }()

		const colName = "ac4_mgr_close_stress"
		cfg := ac4MixedColumnsConfig(DefaultAutoConvergenceTypedStorageConfig())
		_ = ac2CreateCollection(t, initMgr, colName, cfg)
		if err := initMgr.Close(); err != nil {
			t.Fatalf("initMgr.Close: %v", err)
		}

		key := typedColumnL0BufferKey{db: d, name: colName}
		for round := 0; round < 16; round++ {
			mgr := NewCollectionManager(d)
			baseCol, err := mgr.OpenCollection(colName)
			if err != nil {
				_ = mgr.Close()
				t.Fatalf("round %d OpenCollection: %v", round, err)
			}
			// Detach the initial worker before starting the race so concurrent
			// OpenCollection / InsertBatch calls genuinely race cold registration
			// against mgr.Close() while the backend DB remains open.
			retireBackgroundColumnCompactionForCollection(d, colName)

			startCh := make(chan struct{})
			var wg sync.WaitGroup

			// 2 goroutines racing OpenCollection + ensureAutoCompactionStarted.
			for g := 0; g < 2; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-startCh
					for i := 0; i < 8; i++ {
						if c, oErr := mgr.OpenCollection(colName); oErr == nil && c != nil {
							c.ensureAutoCompactionStarted()
						}
						baseCol.ensureAutoCompactionStarted()
					}
				}()
			}

			// 2 goroutines racing InsertBatch against mgr.Close().
			for g := 0; g < 2; g++ {
				wg.Add(1)
				workerID := g
				go func() {
					defer wg.Done()
					<-startCh
					for i := 0; i < 3; i++ {
						ids, docs, _ := ac4MakeMixedDocs(round*100+workerID*20+i*4, 4, int64(724900+round*10+workerID*3+i))
						_, _ = baseCol.InsertBatch(ids, docs)
					}
				}()
			}

			// Closer goroutine closing CollectionManager while backend DB stays open.
			closeErrCh := make(chan error, 1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-startCh
				time.Sleep(time.Duration(round%4) * time.Millisecond)
				closeErrCh <- mgr.Close()
			}()

			close(startCh)
			wg.Wait()
			if err := <-closeErrCh; err != nil {
				t.Fatalf("round %d mgr.Close: %v", round, err)
			}
			if raw, loaded := typedColumnBgWorkers.Load(key); loaded {
				t.Fatalf("round %d: worker leaked in typedColumnBgWorkers after mgr.Close(): %+v", round, raw.(*BackgroundColumnCompactionController).Stats())
			}
		}
	})
}

func ac4MakeBlueskyBatch(startIdx, count int, seed int64) ([][]byte, [][]byte) {
	rng := rand.New(rand.NewSource(seed))
	ids := make([][]byte, count)
	docs := make([][]byte, count)

	collectionsVocab := []string{
		"app.bsky.feed.post",
		"app.bsky.feed.like",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
		"app.bsky.graph.block",
		"app.bsky.feed.threadgate",
		"app.bsky.actor.profile",
		"app.bsky.graph.listitem",
	}
	langs := []string{"en", "ja", "pt", "es", "de", "fr", "ko", "nl"}
	words := []string{
		"bluesky", "atproto", "firehose", "storage", "columnar", "compaction",
		"stream", "network", "federated", "index", "query", "snapshot",
		"latency", "compression", "adaptive", "rollup", "timeline", "post",
	}

	var sb strings.Builder
	sb.Grow(320)
	for i := 0; i < count; i++ {
		idx := startIdx + i
		id := fmt.Sprintf("bsky-%08d", idx)
		ts := int64(1736000000000000) + int64(idx)*250
		r := rng.Intn(100)
		var colName string
		switch {
		case r < 52:
			colName = collectionsVocab[1] // like
		case r < 76:
			colName = collectionsVocab[0] // post
		case r < 88:
			colName = collectionsVocab[2] // repost
		case r < 95:
			colName = collectionsVocab[3] // follow
		default:
			colName = collectionsVocab[4+(r%4)]
		}
		did := fmt.Sprintf("did:plc:bskyuser%06d", rng.Intn(20_000))
		lang := langs[rng.Intn(len(langs))]

		sb.Reset()
		sb.WriteString(`{"_id":"`)
		sb.WriteString(id)
		sb.WriteString(`","time_us":`)
		fmt.Fprintf(&sb, "%d", ts)
		sb.WriteString(`,"collection":"`)
		sb.WriteString(colName)
		sb.WriteString(`","did":"`)
		sb.WriteString(did)
		sb.WriteString(`","text":"`)
		fmt.Fprintf(&sb, "[%s] %s %s %s %s %s #%d",
			lang,
			words[rng.Intn(len(words))],
			words[rng.Intn(len(words))],
			words[rng.Intn(len(words))],
			words[rng.Intn(len(words))],
			words[rng.Intn(len(words))],
			idx%1024,
		)
		sb.WriteString(`"}`)
		ids[i] = []byte(id)
		docs[i] = []byte(sb.String())
	}
	return ids, docs
}

func ac4BlueskyTypedStorageConfig(autoCompaction *TypedStorageAutoCompactionConfig) *ColumnStoreConfig {
	cfg := DefaultAutoConvergenceTypedStorageConfig()
	cfg.AutoCompaction = autoCompaction
	cfg.RetainedPayload = ColumnRetainedPayloadNonColumn
	cfg.Columns = []ColumnStoreColumn{
		{
			Name:      "time_us",
			Path:      "time_us",
			ValueType: ColumnStoreValueInt64,
			Owner:     TypedStorageOwnerColumnPart,
		},
		{
			Name:       "collection",
			Path:       "collection",
			ValueType:  ColumnStoreValueString,
			Owner:      TypedStorageOwnerColumnPart,
			Dictionary: true,
		},
		{
			Name:      "did",
			Path:      "did",
			ValueType: ColumnStoreValueString,
			Owner:     TypedStorageOwnerColumnPart,
		},
		{
			Name:      "text",
			Path:      "text",
			ValueType: ColumnStoreValueString,
			Owner:     TypedStorageOwnerColumnPart,
		},
	}
	cfg.SortKey = []ColumnSortKey{
		{Column: "time_us"},
	}
	return cfg
}

func BenchmarkTypedColumnAutoConvergenceBlueskyShape(b *testing.B) {
	const (
		batches      = 16
		rowsPerBatch = 8192
		totalRows    = batches * rowsPerBatch // 131,072 rows
		l1TargetRows = 32768                  // 16 L0 parts -> 4 L1 parts + 1 TCMR rollup
	)

	preIDs := make([][][]byte, batches)
	preDocs := make([][][]byte, batches)
	for i := 0; i < batches; i++ {
		preIDs[i], preDocs[i] = ac4MakeBlueskyBatch(i*rowsPerBatch, rowsPerBatch, int64(7240900+i))
	}

	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		// Phase 1: Baseline uncompacted L0 (AutoCompaction disabled).
		l0Dir := b.TempDir()
		if err := backenddb.SaveFormatConfig(l0Dir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			b.Fatalf("SaveFormatConfig(L0): %v", err)
		}
		l0DB, err := backenddb.Open(backenddb.Options{
			Dir:                    l0Dir,
			DisableBackgroundPrune: true,
			Durability:             backenddb.DurabilityDurable,
		})
		if err != nil {
			b.Fatalf("Open(L0): %v", err)
		}
		l0Mgr := NewCollectionManager(l0DB)
		if _, err := l0Mgr.CreateCollection(&CollectionMeta{
			Name: "bsky_l0",
			Options: CollectionOptions{
				ColumnStore: ac4BlueskyTypedStorageConfig(nil),
			},
		}); err != nil {
			b.Fatalf("CreateCollection(bsky_l0): %v", err)
		}
		l0Col, err := l0Mgr.OpenCollection("bsky_l0")
		if err != nil {
			b.Fatalf("OpenCollection(bsky_l0): %v", err)
		}
		l0IngestStart := time.Now()
		for i := 0; i < batches; i++ {
			if _, err := l0Col.InsertBatch(preIDs[i], preDocs[i]); err != nil {
				b.Fatalf("L0 InsertBatch(%d): %v", i, err)
			}
		}
		l0IngestDur := time.Since(l0IngestStart)
		l0Parts, err := l0Col.InspectTypedColumnPartMetadata(context.Background())
		if err != nil {
			b.Fatalf("L0 InspectTypedColumnPartMetadata: %v", err)
		}
		l0TCABytes, l0TCAFiles := ac4DirTCABytesAndFiles(b, l0Dir)
		_ = l0Mgr.Close()
		_ = l0DB.Close()

		// Cold rollup query on uncompacted L0.
		l0ColdDB, err := backenddb.Open(backenddb.Options{
			Dir:                    l0Dir,
			DisableBackgroundPrune: true,
			Durability:             backenddb.DurabilityDurable,
		})
		if err != nil {
			b.Fatalf("reopen L0: %v", err)
		}
		l0ColdMgr := NewCollectionManager(l0ColdDB)
		l0ColdCol, err := l0ColdMgr.OpenCollection("bsky_l0")
		if err != nil {
			b.Fatalf("reopen OpenCollection(bsky_l0): %v", err)
		}
		l0QueryStart := time.Now()
		l0Res, err := l0ColdCol.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:                  ColumnPhysicalQueryGroupCount,
			GroupColumn:           "collection",
			AggregateMetadataName: "auto_count_by_collection",
		})
		l0QueryDur := time.Since(l0QueryStart)
		if err != nil {
			b.Fatalf("L0 cold rollup query: %v", err)
		}
		_ = l0ColdMgr.Close()
		_ = l0ColdDB.Close()

		// Phase 2: Autonomous convergence (DefaultAutoConvergenceTypedStorageConfig,
		// zero manual compaction, zero manual rollup consolidation, zero manual GC).
		l1Dir := b.TempDir()
		if err := backenddb.SaveFormatConfig(l1Dir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			b.Fatalf("SaveFormatConfig(L1): %v", err)
		}
		l1DB, err := backenddb.Open(backenddb.Options{
			Dir:                    l1Dir,
			DisableBackgroundPrune: true,
			Durability:             backenddb.DurabilityDurable,
		})
		if err != nil {
			b.Fatalf("Open(L1): %v", err)
		}
		l1Mgr := NewCollectionManager(l1DB)
		if _, err := l1Mgr.CreateCollection(&CollectionMeta{
			Name: "bsky_auto",
			Options: CollectionOptions{
				ColumnStore: ac4BlueskyTypedStorageConfig(&TypedStorageAutoCompactionConfig{
					Enabled:                       true,
					AdaptiveTargetRows:            false,
					TargetMergedPartRows:          l1TargetRows,
					L0CompactThresholdParts:       4,
					IdleTailMerge:                 true,
					IdleQuiesceDelayMillis:        100,
					AutoConsolidateRollups:        true,
					AutoConsolidateRollupMinParts: 4,
				}),
			},
		}); err != nil {
			b.Fatalf("CreateCollection(bsky_auto): %v", err)
		}
		l1Col, err := l1Mgr.OpenCollection("bsky_auto")
		if err != nil {
			b.Fatalf("OpenCollection(bsky_auto): %v", err)
		}
		l1IngestStart := time.Now()
		for i := 0; i < batches; i++ {
			if _, err := l1Col.InsertBatch(preIDs[i], preDocs[i]); err != nil {
				b.Fatalf("L1 InsertBatch(%d): %v", i, err)
			}
		}
		l1IngestDur := time.Since(l1IngestStart)

		ctrl := lookupBackgroundColumnCompactionController(l1Col)
		if ctrl == nil {
			b.Fatal("expected AutoCompaction controller on bsky_auto")
		}
		convergeStart := time.Now()
		deadline := time.Now().Add(60 * time.Second)
		for {
			parts, pErr := l1Col.InspectTypedColumnPartMetadata(context.Background())
			if pErr == nil && len(parts) >= 2 && len(parts) < batches {
				mergeable := false
				for i := 0; i+1 < len(parts); i++ {
					if parts[i].Rows+parts[i+1].Rows <= l1TargetRows {
						mergeable = true
						break
					}
				}
				if !mergeable {
					allZSTDCollection := len(parts) > 0
					for _, p := range parts {
						if p.ColumnCodecs["collection"] != typedcolumn.CompressionZSTD {
							allZSTDCollection = false
							break
						}
					}
					found, coveredParts, coveredRows := ac4InspectActiveRollupCoverage(b, l1Col, "auto_count_by_collection")
					st := ctrl.Stats()
					if allZSTDCollection && found && coveredParts == uint64(len(parts)) && coveredRows == uint64(totalRows) &&
						st.RowsCompacted >= totalRows && st.GCRuns >= 1 && (st.SegmentsDeleted >= 1 || st.PendingSupersededRefs == 0) {
						break
					}
				}
			}
			if time.Now().After(deadline) {
				b.Fatalf("timed out waiting for Bluesky auto-convergence (stats=%+v)", ctrl.Stats())
			}
			time.Sleep(25 * time.Millisecond)
		}
		convergeDur := time.Since(convergeStart)

		l1Parts, err := l1Col.InspectTypedColumnPartMetadata(context.Background())
		if err != nil {
			b.Fatalf("L1 InspectTypedColumnPartMetadata: %v", err)
		}
		l1TCABytes, l1TCAFiles := ac4DirTCABytesAndFiles(b, l1Dir)
		codecSummary := make(map[string]string)
		if len(l1Parts) > 0 {
			for colName, codec := range l1Parts[0].ColumnCodecs {
				codecSummary[colName] = codec.String()
			}
		}
		bgStats := ctrl.Stats()
		_ = l1Mgr.Close()
		_ = l1DB.Close()

		// Cold rollup query on autonomously converged L1.
		l1ColdDB, err := backenddb.Open(backenddb.Options{
			Dir:                    l1Dir,
			DisableBackgroundPrune: true,
			Durability:             backenddb.DurabilityDurable,
		})
		if err != nil {
			b.Fatalf("reopen L1: %v", err)
		}
		l1ColdMgr := NewCollectionManager(l1ColdDB)
		l1ColdCol, err := l1ColdMgr.OpenCollection("bsky_auto")
		if err != nil {
			b.Fatalf("reopen OpenCollection(bsky_auto): %v", err)
		}
		l1QueryStart := time.Now()
		l1Res, err := l1ColdCol.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:                  ColumnPhysicalQueryGroupCount,
			GroupColumn:           "collection",
			AggregateMetadataName: "auto_count_by_collection",
		})
		l1QueryDur := time.Since(l1QueryStart)
		if err != nil {
			b.Fatalf("L1 cold rollup query: %v", err)
		}
		_ = l1ColdMgr.Close()
		_ = l1ColdDB.Close()

		if len(l0Res.Groups) != len(l1Res.Groups) {
			b.Fatalf("group parity mismatch: L0=%d L1=%d", len(l0Res.Groups), len(l1Res.Groups))
		}
		b.ReportMetric(float64(l0TCABytes), "l0_tca_bytes")
		b.ReportMetric(float64(l1TCABytes), "l1_tca_bytes")
		b.ReportMetric(float64(len(l0Parts)), "l0_parts")
		b.ReportMetric(float64(len(l1Parts)), "l1_parts")
		b.ReportMetric(float64(l0Res.Diagnostics.SegmentFileCacheMisses), "l0_cold_seg_misses")
		b.ReportMetric(float64(l1Res.Diagnostics.SegmentFileCacheMisses), "l1_cold_seg_misses")
		b.ReportMetric(float64(l0QueryDur.Microseconds()), "l0_cold_rollup_us")
		b.ReportMetric(float64(l1QueryDur.Microseconds()), "l1_cold_rollup_us")
		b.ReportMetric(float64(convergeDur.Milliseconds()), "converge_ms")

		codecJSON, _ := json.Marshal(codecSummary)
		b.Logf("Bluesky (%d rows, %d batches): L0[%d parts, %d .tca files, %d bytes, ingest=%v, cold_rollup=%v, seg_misses=%d] -> AutoL1[%d parts, %d .tca files, %d bytes (%.1f%% reduction), ingest=%v, converge=%v, cold_rollup=%v, seg_misses=%d, gc_del=%d, codecs=%s]",
			totalRows, batches,
			len(l0Parts), l0TCAFiles, l0TCABytes, l0IngestDur.Round(time.Millisecond), l0QueryDur, l0Res.Diagnostics.SegmentFileCacheMisses,
			len(l1Parts), l1TCAFiles, l1TCABytes, 100.0*(1.0-float64(l1TCABytes)/float64(l0TCABytes)), l1IngestDur.Round(time.Millisecond), convergeDur.Round(time.Millisecond), l1QueryDur, l1Res.Diagnostics.SegmentFileCacheMisses, bgStats.SegmentsDeleted, string(codecJSON),
		)
	}
}
