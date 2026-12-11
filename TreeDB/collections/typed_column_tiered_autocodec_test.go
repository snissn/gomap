package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
)

func ac2OpenDB(t *testing.T, dir string, fresh bool) (*backenddb.DB, *CollectionManager) {
	t.Helper()
	if fresh {
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			t.Fatalf("SaveFormatConfig(%s): %v", dir, err)
		}
	}
	d := openCollectionCommandWALDB(t, dir)
	return d, NewCollectionManager(d)
}

func ac2CreateCollection(t *testing.T, mgr *CollectionManager, name string, cfg *ColumnStoreConfig) *Collection {
	t.Helper()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			ColumnStore: cfg,
		},
	}); err != nil {
		t.Fatalf("CreateCollection(%s): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", name, err)
	}
	return col
}

func ac2TieredAutoCodecConfig(policy TypedColumnCompressionPolicy, profile string) *ColumnStoreConfig {
	return &ColumnStoreConfig{
		Enabled:           true,
		CompressionPolicy: policy,
		AutoCodecProfile:  profile,
		RetainedPayload:   ColumnRetainedPayloadNonColumn,
		Columns: []ColumnStoreColumn{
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
				Name:       "zstd_tag",
				Path:       "zstd_tag",
				ValueType:  ColumnStoreValueString,
				Owner:      TypedStorageOwnerColumnPart,
				Dictionary: true,
			},
			{
				Name:      "entropy",
				Path:      "entropy",
				ValueType: ColumnStoreValueInt64,
				Nullable:  true,
				Owner:     TypedStorageOwnerColumnPart,
			},
		},
		SortKey: []ColumnSortKey{
			{Column: "time_us"},
		},
	}
}

// ac2MakeMixedDocs builds rows whose columns exercise all three AutoCodec
// outcomes:
//   - minlz_val: raw uint32 runs of repeated pseudo-random values (MinLZ-friendly,
//     stays CompressionMinLZ under both AutoCodecSpeed and AutoCodecBalanced)
//   - zstd_tag: Speed-vs-Balanced borderline (MinLZ <= 60% of raw so L0
//     AutoCodecSpeed fast-accepts MinLZ, while ZSTD beats MinLZ by >= 12% so
//     L1 AutoCodecBalanced upgrades to CompressionZSTD)
//   - entropy: high-entropy random int64 values (incompressible -> CompressionNone)
func ac2MakeMixedDocs(startIdx, count int, seed int64) ([][]byte, [][]byte, []int64) {
	rng := rand.New(rand.NewSource(seed))
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	times := make([]int64, count)

	zstdVocab := make([]string, 64)
	for i := range zstdVocab {
		zstdVocab[i] = fmt.Sprintf("tag_%02d", i)
	}
	motif := [16]int{0, 1, 0, 2, 0, 1, 3, 0, 0, 1, 2, 0, 4, 0, 1, 0}

	minlzState := uint64(0x9e3779b97f4a7c15) ^ uint64(seed)
	if minlzState == 0 {
		minlzState = 0x2468ace113579bdf
	}
	var curMinLZ int64
	minlzRunRem := 0

	for i := 0; i < count; i++ {
		idx := startIdx + i
		id := fmt.Sprintf("ac2-%07d", idx)
		ts := int64(1736000000000000) + int64(idx)*1000
		if minlzRunRem == 0 {
			minlzState ^= minlzState << 13
			minlzState ^= minlzState >> 7
			minlzState ^= minlzState << 17
			curMinLZ = int64(minlzState)
			minlzRunRem = 5 + int(minlzState%6)
		}
		minlzRunRem--
		var zIdx int
		if (i/16)%2 == 0 {
			zIdx = motif[i%16]
		} else {
			r := rng.Intn(100)
			switch {
			case r < 55:
				zIdx = r % 3
			case r < 85:
				zIdx = 3 + (r % 9)
			default:
				zIdx = 12 + (r % 32)
			}
		}
		entropy := int64(rng.Uint64())
		ids[i] = []byte(id)
		times[i] = ts
		docs[i] = []byte(fmt.Sprintf(
			`{"_id":%q,"time_us":%d,"minlz_val":%d,"zstd_tag":%q,"entropy":%d,"note":"retained-%04d"}`,
			id, ts, curMinLZ, zstdVocab[zIdx], entropy, idx%64,
		))
	}
	return ids, docs, times
}

func TestTypedColumnTieredAutoCodecConfigNormalizationValidationAndSchemaHash(t *testing.T) {
	cfg := ac2TieredAutoCodecConfig(TieredAutoCodec, "")
	norm, err := normalizeColumnStoreConfig("ac2_events", cfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(TieredAutoCodec): %v", err)
	}
	if norm.CompressionPolicy != TypedColumnTieredAutoCodec {
		t.Fatalf("CompressionPolicy=%q want %q", norm.CompressionPolicy, TypedColumnTieredAutoCodec)
	}
	if norm.TypedColumnCompression != ColumnStoreTypedColumnCompressionAuto {
		t.Fatalf("TypedColumnCompression=%q want %q", norm.TypedColumnCompression, ColumnStoreTypedColumnCompressionAuto)
	}
	if got := TypedColumnCompressionAuto; got != ColumnStoreTypedColumnCompressionAuto {
		t.Fatalf("TypedColumnCompressionAuto=%q want %q", got, ColumnStoreTypedColumnCompressionAuto)
	}
	if norm.TypedColumnSectionCompression != ColumnStoreTypedColumnCompressionAuto {
		t.Fatalf("TypedColumnSectionCompression=%q want %q", norm.TypedColumnSectionCompression, ColumnStoreTypedColumnCompressionAuto)
	}
	if norm.AutoCodecProfile != "" {
		t.Fatalf("AutoCodecProfile=%q want empty default", norm.AutoCodecProfile)
	}

	// Re-normalization must be idempotent.
	renorm, err := normalizeColumnStoreConfig("ac2_events", norm)
	if err != nil {
		t.Fatalf("re-normalizeColumnStoreConfig: %v", err)
	}
	if !columnStoreConfigEqual(norm, renorm) {
		t.Fatalf("re-normalization was not idempotent")
	}

	// AutoCodecProfile normalization, copy, equality, and schema hash inclusion.
	densityCfg := ac2TieredAutoCodecConfig(TieredAutoCodec, " Density ")
	normDensity, err := normalizeColumnStoreConfig("ac2_events", densityCfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(density): %v", err)
	}
	if normDensity.AutoCodecProfile != "density" {
		t.Fatalf("AutoCodecProfile=%q want density", normDensity.AutoCodecProfile)
	}
	copied := normDensity.copy()
	if !columnStoreConfigEqual(normDensity, &copied) {
		t.Fatalf("copy() did not preserve equality")
	}
	if columnStoreConfigEqual(norm, normDensity) {
		t.Fatalf("expected different AutoCodecProfile to fail equality")
	}
	if norm.SchemaHash == normDensity.SchemaHash {
		t.Fatalf("expected AutoCodecProfile to affect SchemaHash (%x == %x)", norm.SchemaHash, normDensity.SchemaHash)
	}

	// Explicit "none" section compression override must be preserved.
	noneSecCfg := ac2TieredAutoCodecConfig(TieredAutoCodec, "balanced")
	noneSecCfg.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionNone
	normNoneSec, err := normalizeColumnStoreConfig("ac2_events", noneSecCfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(none section): %v", err)
	}
	if normNoneSec.TypedColumnSectionCompression != ColumnStoreTypedColumnCompressionNone {
		t.Fatalf("TypedColumnSectionCompression=%q want none", normNoneSec.TypedColumnSectionCompression)
	}

	// Invalid AutoCodecProfile must fail closed across normalize, validate, and policy.
	badProfile := ac2TieredAutoCodecConfig(TieredAutoCodec, "turbo_invalid")
	if _, err := normalizeColumnStoreConfig("ac2_events", badProfile); err == nil {
		t.Fatal("expected invalid AutoCodecProfile to fail normalizeColumnStoreConfig")
	}
	badValidate := norm.copy()
	badValidate.AutoCodecProfile = "turbo_invalid"
	if err := validateColumnStoreConfig("ac2_events", badValidate); err == nil {
		t.Fatal("expected invalid AutoCodecProfile to fail validateColumnStoreConfig")
	}
	var badAdapterOpts typedColumnAdapterOptions
	if err := applyTypedColumnProductionCompressionPolicy(badValidate, false, &badAdapterOpts); !errors.Is(err, errTypedColumnProductionLayoutUnsupported) {
		t.Fatalf("applyTypedColumnProductionCompressionPolicy(invalid profile) err=%v want errTypedColumnProductionLayoutUnsupported", err)
	}

	// Non-empty AutoCodecProfile with Enabled=false must fail closed.
	if _, err := normalizeColumnStoreConfig("ac2_events", &ColumnStoreConfig{AutoCodecProfile: "speed"}); err == nil {
		t.Fatal("expected non-empty AutoCodecProfile with Enabled=false to fail")
	}

	// JSON round-trip preserves auto_codec_profile and compression_policy.
	rawJSON, err := json.Marshal(normDensity)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var decoded ColumnStoreConfig
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if decoded.CompressionPolicy != TypedColumnTieredAutoCodec || decoded.AutoCodecProfile != "density" {
		t.Fatalf("JSON round-trip got policy=%q profile=%q", decoded.CompressionPolicy, decoded.AutoCodecProfile)
	}

	// preparedTypedBatchHasZSTDGranule must return true when AutoCodec is enabled.
	if !preparedTypedBatchHasZSTDGranule(&typedColumnAdapterPreparedBatch{
		Options: typedColumnAdapterOptions{AutoCodec: true},
	}) {
		t.Fatal("preparedTypedBatchHasZSTDGranule must return true when AutoCodec is enabled")
	}
}

func TestTypedColumnTieredAutoCodecPolicyResolution(t *testing.T) {
	// L0 ingest under TypedColumnTieredAutoCodec -> AutoCodecSpeed.
	l0Cfg := ColumnStoreConfig{
		CompressionPolicy:             TypedColumnTieredAutoCodec,
		TypedColumnCompression:        ColumnStoreTypedColumnCompressionAuto,
		TypedColumnSectionCompression: ColumnStoreTypedColumnCompressionAuto,
		AutoCodecProfile:              "density",
	}
	var l0Opts typedColumnAdapterOptions
	if err := applyTypedColumnProductionCompressionPolicy(l0Cfg, false, &l0Opts); err != nil {
		t.Fatalf("L0 policy: %v", err)
	}
	if !l0Opts.AutoCodec || l0Opts.AutoCodecOptions.Profile != typedcolumn.AutoCodecSpeed {
		t.Fatalf("L0 AutoCodec=(%v, %s) want (true, speed)", l0Opts.AutoCodec, l0Opts.AutoCodecOptions.Profile)
	}
	if !l0Opts.SectionAutoCodec || l0Opts.SectionAutoCodecOptions.Profile != typedcolumn.AutoCodecSpeed {
		t.Fatalf("L0 SectionAutoCodec=(%v, %s) want (true, speed)", l0Opts.SectionAutoCodec, l0Opts.SectionAutoCodecOptions.Profile)
	}

	// L1 compaction under TypedColumnTieredAutoCodec (with empty AutoCodecProfile) -> AutoCodecBalanced.
	l1DefaultCfg := ColumnStoreConfig{
		CompressionPolicy:             TypedColumnTieredAutoCodec,
		TypedColumnCompression:        ColumnStoreTypedColumnCompressionAuto,
		TypedColumnSectionCompression: ColumnStoreTypedColumnCompressionAuto,
	}
	allowZSTD := applyCompactionTypedColumnCompressionOverride(&l1DefaultCfg, ColumnStoreTypedColumnCompressionAuto)
	if allowZSTD {
		t.Fatalf("expected allowCompactionZSTD=false for Auto")
	}
	var l1DefaultOpts typedColumnAdapterOptions
	if err := applyTypedColumnProductionCompressionPolicy(l1DefaultCfg, allowZSTD, &l1DefaultOpts); err != nil {
		t.Fatalf("L1 default policy: %v", err)
	}
	if !l1DefaultOpts.AutoCodec || l1DefaultOpts.AutoCodecOptions.Profile != typedcolumn.AutoCodecBalanced {
		t.Fatalf("L1 default AutoCodec=(%v, %s) want (true, balanced)", l1DefaultOpts.AutoCodec, l1DefaultOpts.AutoCodecOptions.Profile)
	}

	// L1 compaction under TypedColumnTieredAutoCodec with explicit AutoCodecProfile="density" -> AutoCodecDensity.
	l1DensityCfg := l0Cfg.copy()
	applyCompactionTypedColumnCompressionOverride(&l1DensityCfg, ColumnStoreTypedColumnCompressionAuto)
	var l1DensityOpts typedColumnAdapterOptions
	if err := applyTypedColumnProductionCompressionPolicy(l1DensityCfg, false, &l1DensityOpts); err != nil {
		t.Fatalf("L1 density policy: %v", err)
	}
	if !l1DensityOpts.AutoCodec || l1DensityOpts.AutoCodecOptions.Profile != typedcolumn.AutoCodecDensity {
		t.Fatalf("L1 density AutoCodec=(%v, %s) want (true, density)", l1DensityOpts.AutoCodec, l1DensityOpts.AutoCodecOptions.Profile)
	}

	// Explicit single-tier TypedColumnCompressionAuto uses AutoCodecProfile (default Balanced).
	explicitAutoCfg := ColumnStoreConfig{
		TypedColumnCompression:        TypedColumnCompressionAuto,
		TypedColumnSectionCompression: TypedColumnCompressionAuto,
	}
	var explicitOpts typedColumnAdapterOptions
	if err := applyTypedColumnProductionCompressionPolicy(explicitAutoCfg, false, &explicitOpts); err != nil {
		t.Fatalf("explicit auto policy: %v", err)
	}
	if !explicitOpts.AutoCodec || explicitOpts.AutoCodecOptions.Profile != typedcolumn.AutoCodecBalanced {
		t.Fatalf("explicit AutoCodec=(%v, %s) want (true, balanced)", explicitOpts.AutoCodec, explicitOpts.AutoCodecOptions.Profile)
	}
}

func TestTypedColumnTieredAutoCodecEndToEndL0SpeedToL1BalancedReopenAndNoLoop(t *testing.T) {
	dir := t.TempDir()
	d, mgr := ac2OpenDB(t, dir, true)
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = d.Close()
		}
	}()

	col := ac2CreateCollection(t, mgr, "ac2_tiered", ac2TieredAutoCodecConfig(TieredAutoCodec, ""))

	const (
		batches     = 4
		rowsPerPart = 2048
		totalRows   = batches * rowsPerPart
	)
	allIDs := make([][]byte, 0, totalRows)
	allDocs := make([][]byte, 0, totalRows)
	var wantRangeCount int64
	var wantRangeSum int64
	rangeLow := int64(1736000000000000) + 1000*1000
	rangeHigh := int64(1736000000000000) + 5000*1000

	for b := 0; b < batches; b++ {
		ids, docs, times := ac2MakeMixedDocs(b*rowsPerPart, rowsPerPart, int64(723820+b))
		for _, ts := range times {
			if ts >= rangeLow && ts <= rangeHigh {
				wantRangeCount++
				wantRangeSum += ts
			}
		}
		allIDs = append(allIDs, ids...)
		allDocs = append(allDocs, docs...)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", b, err)
		}
	}

	// Inspect L0 parts: sealed under AutoCodecSpeed (MinLZ-first).
	l0Parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(L0): %v", err)
	}
	if len(l0Parts) != batches {
		t.Fatalf("L0 parts=%d want %d", len(l0Parts), batches)
	}
	for _, p := range l0Parts {
		if got := p.ColumnCodecs["minlz_val"]; got != typedcolumn.CompressionMinLZ {
			t.Fatalf("L0 gen=%d minlz_val=%s want minlz", p.Generation, got)
		}
		if got := p.ColumnCodecs["zstd_tag"]; got != typedcolumn.CompressionMinLZ {
			t.Fatalf("L0 gen=%d zstd_tag=%s want minlz under AutoCodecSpeed", p.Generation, got)
		}
		if got := p.ColumnCodecs["entropy"]; got != typedcolumn.CompressionNone {
			t.Fatalf("L0 gen=%d entropy=%s want none", p.Generation, got)
		}
	}

	// Compact L0 -> L1 WITHOUT passing TypedColumnCompression explicitly.
	// TieredAutoCodec must merge sub-target L0 parts into L1 using AutoCodecBalanced.
	compactStats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		TargetMergedPartRows: totalRows * 4, // intentionally > totalRows to also test sub-target convergence!
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(1st): %v", err)
	}
	if !compactStats.Compacted || compactStats.RowsCompacted != totalRows {
		t.Fatalf("1st ColumnStoreCompact unexpected stats: %+v", compactStats)
	}

	l1Parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(L1): %v", err)
	}
	if len(l1Parts) != 1 {
		t.Fatalf("L1 parts=%d want 1", len(l1Parts))
	}
	l1 := l1Parts[0]
	if got := l1.ColumnCodecs["minlz_val"]; got != typedcolumn.CompressionMinLZ {
		t.Fatalf("L1 minlz_val=%s want minlz", got)
	}
	if got := l1.ColumnCodecs["zstd_tag"]; got != typedcolumn.CompressionZSTD {
		t.Fatalf("L1 zstd_tag=%s want zstd under AutoCodecBalanced", got)
	}
	if got := l1.ColumnCodecs["entropy"]; got != typedcolumn.CompressionNone {
		t.Fatalf("L1 entropy=%s want none", got)
	}

	// 2nd ColumnStoreCompact MUST be a no-op (no infinite recompaction loop!).
	secondStats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		TargetMergedPartRows: totalRows * 4,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(2nd): %v", err)
	}
	if secondStats.Compacted {
		t.Fatalf("2nd ColumnStoreCompact unexpectedly compacted (infinite loop risk): %+v", secondStats)
	}

	// Close & reopen to verify durable reopen + queries over mixed-codec L1 part.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}
	closed = true

	d, mgr = ac2OpenDB(t, dir, false)
	closed = false
	col, err = mgr.OpenCollection("ac2_tiered")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}

	for _, idx := range []int{0, 1, rowsPerPart - 1, rowsPerPart, totalRows / 2, totalRows - 1} {
		got, err := col.Get(allIDs[idx])
		if err != nil {
			t.Fatalf("Get(idx=%d): %v", idx, err)
		}
		assertJSONEqualSemanticStream(t, allIDs[idx], got, allDocs[idx])
	}

	aggRes, err := col.RunTypedColumnInt64PredicateAggregate(TypedColumnInt64PredicateAggregateRequest{
		Column:     "time_us",
		Kind:       TypedColumnInt64PredicateRange,
		Low:        rangeLow,
		High:       rangeHigh,
		Expression: TypedColumnInt64AggregateIdentity,
	})
	if err != nil {
		t.Fatalf("RunTypedColumnInt64PredicateAggregate: %v", err)
	}
	if aggRes.Diagnostics.Fallback {
		t.Fatalf("predicate aggregate fell back: %q", aggRes.Diagnostics.FallbackReason)
	}
	if aggRes.Count != wantRangeCount || aggRes.Sum != wantRangeSum {
		t.Fatalf("aggregate got (%d, %d) want (%d, %d)", aggRes.Count, aggRes.Sum, wantRangeCount, wantRangeSum)
	}
}

func TestColumnStoreCompactAutoLegacyRecompressAndIdempotency(t *testing.T) {
	for _, globalSort := range []bool{false, true} {
		name := "window_merge"
		if globalSort {
			name = "global_sort_merge"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := ac2OpenDB(t, dir, true)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			// Legacy LZ4 collection with a single part.
			cfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
			cfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionLZ4
			col := ac2CreateCollection(t, mgr, "ac2_legacy_lz4", cfg)

			ids, docs, _ := ac2MakeMixedDocs(0, 2048, 723830)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			before, err := col.InspectTypedColumnPartMetadata(context.Background())
			if err != nil {
				t.Fatalf("InspectTypedColumnPartMetadata(before): %v", err)
			}
			if len(before) != 1 || before[0].ColumnCodecs["minlz_val"] != typedcolumn.CompressionLZ4 {
				t.Fatalf("expected single LZ4 part before compaction, got %+v", before)
			}

			// 1st compaction targeting Auto MUST recompress legacy LZ4 into {None, MinLZ, ZSTD}.
			compactOpts := ColumnStoreCompactOptions{
				MergeInsertOnlyParts:   true,
				GlobalSortMerge:        globalSort,
				TargetMergedPartRows:   128000,
				TypedColumnCompression: ColumnStoreTypedColumnCompressionAuto,
			}
			first, err := col.ColumnStoreCompact(context.Background(), compactOpts)
			if err != nil {
				t.Fatalf("1st ColumnStoreCompact(Auto): %v", err)
			}
			if !first.Compacted {
				t.Fatalf("expected 1st ColumnStoreCompact(Auto) to recompress legacy LZ4 part")
			}

			after, err := col.InspectTypedColumnPartMetadata(context.Background())
			if err != nil {
				t.Fatalf("InspectTypedColumnPartMetadata(after): %v", err)
			}
			if len(after) != 1 {
				t.Fatalf("expected 1 part after compaction, got %d", len(after))
			}
			for colName, codec := range after[0].ColumnCodecs {
				switch codec {
				case typedcolumn.CompressionNone, typedcolumn.CompressionMinLZ, typedcolumn.CompressionZSTD:
				default:
					t.Fatalf("column %q still has non-auto codec %s after Auto compaction", colName, codec)
				}
			}

			// 2nd compaction targeting Auto MUST be a no-op (no infinite loop).
			second, err := col.ColumnStoreCompact(context.Background(), compactOpts)
			if err != nil {
				t.Fatalf("2nd ColumnStoreCompact(Auto): %v", err)
			}
			if second.Compacted {
				t.Fatalf("2nd ColumnStoreCompact(Auto) unexpectedly compacted again: %+v", second)
			}

			// Spot-check data integrity.
			for _, idx := range []int{0, 1024, len(ids) - 1} {
				got, err := col.Get(ids[idx])
				if err != nil {
					t.Fatalf("Get(idx=%d): %v", idx, err)
				}
				assertJSONEqualSemanticStream(t, ids[idx], got, docs[idx])
			}
		})
	}
}

func ac2InspectPartAutoCodecProfiles(t *testing.T, col *Collection) map[uint64]string {
	t.Helper()
	state, closeState, err := col.loadColumnStoreCompactionState(context.Background())
	if closeState != nil {
		defer closeState()
	}
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(col.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
	}
	defer func() { _ = readCache.close() }()

	out := make(map[uint64]string)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			t.Fatalf("decodeColumnManifestPartRecord: %v", err)
		}
		if part.PartRole == ColumnManifestPartRoleTombstone {
			continue
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.PartID == typedColumnPartAssetPartID {
			img, err := readTypedColumnPartImageManifestForCompaction(&readCache, part.AssetRef)
			if err != nil {
				t.Fatalf("readTypedColumnPartImageManifestForCompaction(gen=%d): %v", part.AssetRef.Generation, err)
			}
			out[part.AssetRef.Generation] = img.AutoCodecProfile
		}
	}
	return out
}

func TestTypedColumnTieredAutoCodecSinglePartProfileTransitionsAndIdempotency(t *testing.T) {
	const batchRows = 2048
	cases := []struct {
		name                 string
		targetMergedPartRows int
		globalSortMerge      bool
	}{
		{
			name:                 "lone_sub_target_window_merge",
			targetMergedPartRows: batchRows * 4,
			globalSortMerge:      false,
		},
		{
			name:                 "exact_full_size_window_merge",
			targetMergedPartRows: batchRows,
			globalSortMerge:      false,
		},
		{
			name:                 "single_part_global_sort_merge",
			targetMergedPartRows: batchRows * 4,
			globalSortMerge:      true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := ac2OpenDB(t, dir, true)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			col := ac2CreateCollection(t, mgr, "ac2_single_"+tc.name, ac2TieredAutoCodecConfig(TieredAutoCodec, ""))
			ids, docs, _ := ac2MakeMixedDocs(0, batchRows, 723840)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			l0Parts, err := col.InspectTypedColumnPartMetadata(context.Background())
			if err != nil {
				t.Fatalf("InspectTypedColumnPartMetadata(L0): %v", err)
			}
			if len(l0Parts) != 1 {
				t.Fatalf("L0 parts=%d want 1", len(l0Parts))
			}
			l0Profiles := ac2InspectPartAutoCodecProfiles(t, col)
			if got := l0Profiles[l0Parts[0].Generation]; got != typedcolumn.AutoCodecSpeed.String() {
				t.Fatalf("L0 AutoCodecProfile=%q want %q", got, typedcolumn.AutoCodecSpeed.String())
			}
			if got := l0Parts[0].ColumnCodecs["zstd_tag"]; got != typedcolumn.CompressionMinLZ {
				t.Fatalf("L0 zstd_tag=%s want minlz under AutoCodecSpeed", got)
			}

			compactOpts := ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				GlobalSortMerge:      tc.globalSortMerge,
				TargetMergedPartRows: tc.targetMergedPartRows,
			}
			first, err := col.ColumnStoreCompact(context.Background(), compactOpts)
			if err != nil {
				t.Fatalf("1st ColumnStoreCompact: %v", err)
			}
			if !first.Compacted || first.RowsCompacted != batchRows {
				t.Fatalf("1st ColumnStoreCompact unexpected stats: %+v", first)
			}

			l1Parts, err := col.InspectTypedColumnPartMetadata(context.Background())
			if err != nil {
				t.Fatalf("InspectTypedColumnPartMetadata(L1): %v", err)
			}
			if len(l1Parts) != 1 {
				t.Fatalf("L1 parts=%d want 1", len(l1Parts))
			}
			l1Profiles := ac2InspectPartAutoCodecProfiles(t, col)
			if got := l1Profiles[l1Parts[0].Generation]; got != typedcolumn.AutoCodecBalanced.String() {
				t.Fatalf("L1 AutoCodecProfile=%q want %q", got, typedcolumn.AutoCodecBalanced.String())
			}
			if got := l1Parts[0].ColumnCodecs["minlz_val"]; got != typedcolumn.CompressionMinLZ {
				t.Fatalf("L1 minlz_val=%s want minlz", got)
			}
			if got := l1Parts[0].ColumnCodecs["zstd_tag"]; got != typedcolumn.CompressionZSTD {
				t.Fatalf("L1 zstd_tag=%s want zstd under AutoCodecBalanced", got)
			}
			if got := l1Parts[0].ColumnCodecs["entropy"]; got != typedcolumn.CompressionNone {
				t.Fatalf("L1 entropy=%s want none", got)
			}

			// 2nd compact MUST be a no-op once converged to AutoCodecBalanced.
			second, err := col.ColumnStoreCompact(context.Background(), compactOpts)
			if err != nil {
				t.Fatalf("2nd ColumnStoreCompact: %v", err)
			}
			if second.Compacted {
				t.Fatalf("2nd ColumnStoreCompact unexpectedly compacted again: %+v", second)
			}

			for _, idx := range []int{0, 1, batchRows / 2, batchRows - 1} {
				got, err := col.Get(ids[idx])
				if err != nil {
					t.Fatalf("Get(idx=%d): %v", idx, err)
				}
				assertJSONEqualSemanticStream(t, ids[idx], got, docs[idx])
			}
		})
	}
}

func TestTypedColumnTieredAutoCodecBackgroundCompactionFullSizeAndIdleTailConvergence(t *testing.T) {
	const batchRows = 2048
	cases := []struct {
		name                 string
		batches              int
		l0Threshold          int
		targetMergedPartRows int
		idleTailMerge        bool
	}{
		{
			name:                 "exact_full_size_threshold",
			batches:              2,
			l0Threshold:          2,
			targetMergedPartRows: batchRows,
			idleTailMerge:        false,
		},
		{
			name:                 "lone_full_size_idle_tail",
			batches:              1,
			l0Threshold:          4,
			targetMergedPartRows: batchRows,
			idleTailMerge:        true,
		},
		{
			name:                 "lone_sub_target_idle_tail",
			batches:              1,
			l0Threshold:          4,
			targetMergedPartRows: batchRows * 4,
			idleTailMerge:        true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := ac2OpenDB(t, dir, true)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			col := ac2CreateCollection(t, mgr, "ac2_bg_"+tc.name, ac2TieredAutoCodecConfig(TieredAutoCodec, ""))
			allIDs := make([][]byte, 0, tc.batches*batchRows)
			allDocs := make([][]byte, 0, tc.batches*batchRows)
			for b := 0; b < tc.batches; b++ {
				ids, docs, _ := ac2MakeMixedDocs(b*batchRows, batchRows, int64(723860+b))
				allIDs = append(allIDs, ids...)
				allDocs = append(allDocs, docs...)
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch(%d): %v", b, err)
				}
			}

			// Confirm L0 parts start stamped AutoCodecSpeed before bg compaction.
			l0Profiles := ac2InspectPartAutoCodecProfiles(t, col)
			if len(l0Profiles) != tc.batches {
				t.Fatalf("L0 parts=%d want %d", len(l0Profiles), tc.batches)
			}
			for gen, prof := range l0Profiles {
				if prof != typedcolumn.AutoCodecSpeed.String() {
					t.Fatalf("L0 gen=%d profile=%q want %q", gen, prof, typedcolumn.AutoCodecSpeed.String())
				}
			}

			ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
				L0CompactThresholdParts: tc.l0Threshold,
				TargetMergedPartRows:    tc.targetMergedPartRows,
				IdleTailMerge:           tc.idleTailMerge,
				IdleQuiesceDelay:        15 * time.Millisecond,
				PollInterval:            15 * time.Millisecond,
				DisableEagerGC:          true,
			})
			if err != nil {
				t.Fatalf("StartBackgroundColumnCompaction: %v", err)
			}
			defer ctrl.Stop()

			deadline := time.Now().Add(10 * time.Second)
			for {
				profiles := ac2InspectPartAutoCodecProfiles(t, col)
				allBalanced := len(profiles) == tc.batches
				for _, prof := range profiles {
					if prof != typedcolumn.AutoCodecBalanced.String() {
						allBalanced = false
						break
					}
				}
				if allBalanced && ctrl.Stats().CompactionsPerformed > 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("timed out waiting for bg compaction to upgrade L0 speed -> L1 balanced; profiles=%v stats=%+v", profiles, ctrl.Stats())
				}
				time.Sleep(20 * time.Millisecond)
			}

			// Wait across several poll cycles to verify zero spinning once converged.
			compactionsAfterConverge := ctrl.Stats().CompactionsPerformed
			if compactionsAfterConverge == 0 {
				t.Fatalf("expected at least 1 background compaction, got stats=%+v", ctrl.Stats())
			}
			time.Sleep(120 * time.Millisecond)
			if got := ctrl.Stats().CompactionsPerformed; got != compactionsAfterConverge {
				t.Fatalf("background compaction spun after converging: compactions %d -> %d (stats=%+v)", compactionsAfterConverge, got, ctrl.Stats())
			}
			ctrl.Stop()

			l1Parts, err := col.InspectTypedColumnPartMetadata(context.Background())
			if err != nil {
				t.Fatalf("InspectTypedColumnPartMetadata(L1): %v", err)
			}
			if len(l1Parts) != tc.batches {
				t.Fatalf("L1 parts=%d want %d", len(l1Parts), tc.batches)
			}
			for _, p := range l1Parts {
				if got := p.ColumnCodecs["minlz_val"]; got != typedcolumn.CompressionMinLZ {
					t.Fatalf("L1 gen=%d minlz_val=%s want minlz", p.Generation, got)
				}
				if got := p.ColumnCodecs["zstd_tag"]; got != typedcolumn.CompressionZSTD {
					t.Fatalf("L1 gen=%d zstd_tag=%s want zstd", p.Generation, got)
				}
				if got := p.ColumnCodecs["entropy"]; got != typedcolumn.CompressionNone {
					t.Fatalf("L1 gen=%d entropy=%s want none", p.Generation, got)
				}
			}

			for _, idx := range []int{0, 1, len(allIDs) / 2, len(allIDs) - 1} {
				got, err := col.Get(allIDs[idx])
				if err != nil {
					t.Fatalf("Get(idx=%d): %v", idx, err)
				}
				assertJSONEqualSemanticStream(t, allIDs[idx], got, allDocs[idx])
			}
		})
	}
}
