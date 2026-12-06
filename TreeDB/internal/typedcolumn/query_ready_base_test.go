package typedcolumn

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crc"
)

var queryReadyBaseCRCTable = crc32.MakeTable(crc32.Castagnoli)

func TestQueryReadyBaseGenerationReopenParity(t *testing.T) {
	identity := queryReadyBaseTestIdentity(41)
	image := mustTransplantImage(t, mustTransplantPart(t, 701, transplantTestOptions([]SortKeyColumn{{Column: "id"}}), transplantTestBatch()))
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 17, Image: image}})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	path := filepath.Join(t.TempDir(), "base.qrb")
	if err := os.WriteFile(path, result.Bytes, 0o600); err != nil {
		t.Fatalf("write base: %v", err)
	}
	var base *QueryReadyBaseGeneration
	if queryReadyBaseMmapSupported() {
		base, err = OpenQueryReadyBaseGenerationFile(path, identity)
		if err != nil {
			t.Fatalf("OpenQueryReadyBaseGenerationFile: %v", err)
		}
	} else {
		if _, err := OpenQueryReadyBaseGenerationFile(path, identity); err == nil || !strings.Contains(err.Error(), "mmap") {
			t.Fatalf("unsupported mmap err=%v", err)
		}
		reopenedBytes, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read base: %v", err)
		}
		base, err = OpenQueryReadyBaseGeneration(reopenedBytes, identity)
		if err != nil {
			t.Fatalf("OpenQueryReadyBaseGeneration: %v", err)
		}
	}
	t.Cleanup(func() { _ = base.Close() })
	if len(base.Parts) != 1 || base.Parts[0].Dependency.SourceGeneration != 17 {
		t.Fatalf("parts=%+v", base.Parts)
	}
	part, err := ColumnPartFromImage(base.Parts[0].Image)
	if err != nil {
		t.Fatalf("ColumnPartFromImage: %v", err)
	}
	scan, err := part.NewScanner().ScanProjected([]string{"value", "kind_code"})
	if err != nil {
		t.Fatalf("ScanProjected: %v", err)
	}
	assertTransplantInt64s(t, "value", scan.Columns["value"], []int64{100, 200, 300, 400, 500, 600})
	assertTransplantInt64s(t, "kind_code", scan.Columns["kind_code"], []int64{0, 0, 1, 1, 1, 2})
}

func TestQueryReadyBaseStreamingPlanRejectsChangedSecondPassSource(t *testing.T) {
	identity := queryReadyBaseTestIdentity(42)
	image := mustTransplantImage(t, mustTransplantPart(t, 702, transplantTestOptions([]SortKeyColumn{{Column: "id"}}), transplantTestBatch()))
	planner, err := NewQueryReadyBaseStreamingPlanner(identity, 1)
	if err != nil {
		t.Fatal(err)
	}
	input := QueryReadyBasePartInput{SourceGeneration: 17, Image: image}
	if err := planner.Add(input); err != nil {
		t.Fatal(err)
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatal(err)
	}
	changed := input
	changed.Image.Bytes = slices.Clone(input.Image.Bytes)
	changed.Image.Bytes[len(changed.Image.Bytes)-1] ^= 1
	if _, err := plan.Emit(func(int) (QueryReadyBasePartInput, error) { return changed, nil }); err == nil {
		t.Fatal("second-pass changed source unexpectedly emitted")
	}
}

func TestQueryReadyBaseStreamingPlanMatchesLegacyBuildWithShuffledInputs(t *testing.T) {
	identity := queryReadyBaseTestIdentity(43)
	left := mustTransplantImage(t, mustTransplantPart(t, 703, transplantTestOptions([]SortKeyColumn{{Column: "id"}}), transplantTestBatch()))
	right := mustTransplantImage(t, mustTransplantPart(t, 704, transplantTestOptions([]SortKeyColumn{{Column: "id"}}), transplantTestBatch()))
	inputs := []QueryReadyBasePartInput{{SourceGeneration: 18, Image: right}, {SourceGeneration: 17, Image: left}}
	legacy, err := BuildQueryReadyBaseGeneration(identity, inputs)
	if err != nil {
		t.Fatal(err)
	}
	planner, err := NewQueryReadyBaseStreamingPlanner(identity, len(inputs))
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range inputs {
		if err := planner.Add(input); err != nil {
			t.Fatal(err)
		}
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatal(err)
	}
	streamed, err := plan.Emit(func(ordinal int) (QueryReadyBasePartInput, error) { return inputs[ordinal], nil })
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(streamed.Bytes, legacy.Bytes) {
		t.Fatal("streaming QRBG bytes differ from legacy build")
	}
}

func TestQueryReadyBaseGenerationRejectsCorruptionAndTruncation(t *testing.T) {
	identity := queryReadyBaseTestIdentity(42)
	image := mustTransplantImage(t, mustTransplantPart(t, 702, transplantTestOptions(nil), transplantTestBatch()))
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 18, Image: image}})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	for _, tc := range []struct {
		name string
		data []byte
		want string
	}{
		{name: "truncated", data: result.Bytes[:len(result.Bytes)-1], want: "total bytes"},
		{name: "payload checksum", data: queryReadyBaseCorruptLastByte(result.Bytes), want: "checksum"},
		{name: "padding", data: queryReadyBaseCorruptByte(result.Bytes, queryReadyBaseHeaderBytes+queryReadyBasePartEntryBytes), want: "padding"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := OpenQueryReadyBaseGeneration(tc.data, identity)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err=%v want containing %q", err, tc.want)
			}
		})
	}
}

func TestQueryReadyBaseGenerationRejectsUnaccountedTrailingBytes(t *testing.T) {
	identity := queryReadyBaseTestIdentity(48)
	image := mustTransplantImage(t, mustTransplantPart(t, 708, transplantTestOptions(nil), transplantTestBatch()))
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 25, Image: image}})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	shorter := mustTransplantImage(t, mustTransplantPart(t, 708, transplantTestOptions(nil), transplantConstantBatch(1, 42)))
	forged := queryReadyBaseReplaceFinalPartWithShorterImage(t, result.Bytes, shorter)
	if _, err := OpenQueryReadyBaseGeneration(forged, identity); err == nil || !strings.Contains(err.Error(), "padding") {
		t.Fatalf("forged unaccounted bytes err=%v want padding rejection", err)
	}
}

func TestQueryReadyBaseGenerationRejectsSchemaOrGenerationMismatch(t *testing.T) {
	identity := queryReadyBaseTestIdentity(43)
	image := mustTransplantImage(t, mustTransplantPart(t, 703, transplantTestOptions(nil), transplantTestBatch()))
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 19, Image: image}})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	wrongGeneration := identity
	wrongGeneration.Generation++
	if _, err := OpenQueryReadyBaseGeneration(result.Bytes, wrongGeneration); err == nil || !strings.Contains(err.Error(), "generation") {
		t.Fatalf("generation mismatch err=%v", err)
	}
	wrongSchema := identity
	wrongSchema.SchemaHash[0] ^= 0xff
	if _, err := OpenQueryReadyBaseGeneration(result.Bytes, wrongSchema); err == nil || !strings.Contains(err.Error(), "schema") {
		t.Fatalf("schema mismatch err=%v", err)
	}
}

func TestQueryReadyBaseGenerationBuildIsDeterministic(t *testing.T) {
	identity := queryReadyBaseTestIdentity(44)
	left := mustTransplantImage(t, mustTransplantPart(t, 705, transplantTestOptions(nil), transplantTestBatch()))
	right := mustTransplantImage(t, mustTransplantPart(t, 704, transplantTestOptions(nil), transplantTestBatch()))
	a, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 22, Image: left}, {SourceGeneration: 21, Image: right}})
	if err != nil {
		t.Fatalf("build a: %v", err)
	}
	b, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 21, Image: right}, {SourceGeneration: 22, Image: left}})
	if err != nil {
		t.Fatalf("build b: %v", err)
	}
	if !slices.Equal(a.Bytes, b.Bytes) {
		t.Fatalf("deterministic builds differ: %d/%d bytes", len(a.Bytes), len(b.Bytes))
	}
	if a.Dependencies[0].PartID != 704 || a.Dependencies[1].PartID != 705 {
		t.Fatalf("dependency order=%+v", a.Dependencies)
	}
}

func TestQueryReadyBaseGenerationPersistsDensePartLocalPrimaryIDDomains(t *testing.T) {
	identity := queryReadyBaseTestIdentity(45)
	left := queryReadyDeltaTestImage(t, 711, map[int64]int64{0: 10, 1: 11})
	right := queryReadyDeltaTestImage(t, 712, map[int64]int64{0: 20, 1: 21})
	built, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{
		{SourceGeneration: 44, Image: left, PrimaryIDMode: QueryReadyPrimaryIDDensePartLocal, PrimaryIDBase: 0},
		{SourceGeneration: 44, Image: right, PrimaryIDMode: QueryReadyPrimaryIDDensePartLocal, PrimaryIDBase: 2},
	})
	if err != nil {
		t.Fatalf("build dense part-local base: %v", err)
	}
	base, err := OpenQueryReadyBaseGeneration(built.Bytes, identity)
	if err != nil {
		t.Fatalf("open dense part-local base: %v", err)
	}
	defer func() { _ = base.Close() }()
	if got := base.Dependencies; len(got) != 2 || got[0].PrimaryIDMode != QueryReadyPrimaryIDDensePartLocal || got[0].PrimaryIDBase != 0 || got[1].PrimaryIDBase != 2 {
		t.Fatalf("persisted dependencies=%+v", got)
	}
	reader, err := NewQueryReadyBaseDeltaReader(base, nil, QueryReadyBaseDeltaOptions{SnapshotGeneration: identity.Generation, Bound: QueryReadyDeltaBoundPolicy{MaxVisibleGenerations: 1, MaxRows: 4, MaxBytes: 1 << 20}})
	if err != nil {
		t.Fatalf("open dense part-local reader: %v", err)
	}
	if stats := reader.reader.VisibilityStats(); stats.InputRows != 4 || stats.VisibleRows != 4 || stats.SupersededRows != 0 {
		t.Fatalf("visibility stats=%+v", stats)
	}
	for primaryID, want := range []int64{10, 11, 20, 21} {
		got, ok, err := reader.ValueAtLatest(int64(primaryID), "value")
		if err != nil || !ok || got != want {
			t.Fatalf("primary ID %d value=(%d,%v,%v) want=%d", primaryID, got, ok, err, want)
		}
		cached, cachedOK := reader.reader.LatestLocator(int64(primaryID))
		scanned, scannedOK := reader.reader.ScanLatestLocator(int64(primaryID))
		if !cachedOK || !scannedOK || cached != scanned {
			t.Fatalf("primary ID %d cached/scanned locator=(%+v,%v)/(%+v,%v)", primaryID, cached, cachedOK, scanned, scannedOK)
		}
	}
}

func TestQueryReadyBaseGenerationRejectsNonDensePartLocalPrimaryIDs(t *testing.T) {
	identity := queryReadyBaseTestIdentity(46)
	image := queryReadyDeltaTestImage(t, 713, map[int64]int64{1: 10, 2: 20})
	_, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{
		SourceGeneration: 45,
		Image:            image,
		PrimaryIDMode:    QueryReadyPrimaryIDDensePartLocal,
	}})
	if err == nil || !strings.Contains(err.Error(), "dense part-local ID") {
		t.Fatalf("non-dense primary IDs err=%v", err)
	}
}

func TestQueryReadyBaseGenerationEmptyBaseReopens(t *testing.T) {
	identity := queryReadyBaseTestIdentity(47)
	result, err := BuildQueryReadyBaseGeneration(identity, nil)
	if err != nil {
		t.Fatalf("build empty base: %v", err)
	}
	base, err := OpenQueryReadyBaseGeneration(result.Bytes, identity)
	if err != nil {
		t.Fatalf("open empty base: %v", err)
	}
	if len(base.Parts) != 0 || base.Stats.Rows != 0 || base.Stats.WholePartDecodes != 0 {
		t.Fatalf("empty base=%+v stats=%+v", base.Parts, base.Stats)
	}
}

func TestQueryReadyBaseGenerationOpenAvoidsWholePartDecode(t *testing.T) {
	identity := queryReadyBaseTestIdentity(45)
	image := mustTransplantImage(t, mustTransplantPart(t, 706, transplantTestOptions(nil), transplantTestBatch()))
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 23, Image: image}})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	path := filepath.Join(t.TempDir(), "base.qrb")
	if err := os.WriteFile(path, result.Bytes, 0o600); err != nil {
		t.Fatalf("write base: %v", err)
	}
	var base *QueryReadyBaseGeneration
	if queryReadyBaseMmapSupported() {
		base, err = OpenQueryReadyBaseGenerationFile(path, identity)
		if err != nil {
			t.Fatalf("open base: %v", err)
		}
	} else {
		if _, err := OpenQueryReadyBaseGenerationFile(path, identity); err == nil || !strings.Contains(err.Error(), "mmap") {
			t.Fatalf("unsupported mmap err=%v", err)
		}
		base, err = OpenQueryReadyBaseGeneration(result.Bytes, identity)
		if err != nil {
			t.Fatalf("open in-memory base: %v", err)
		}
	}
	t.Cleanup(func() { _ = base.Close() })
	if base.Stats.Mapped != queryReadyBaseMmapSupported() || base.Stats.BytesCopied != 0 || base.Stats.WholePartDecodes != 0 || base.Stats.DictionaryConstructions != 0 {
		t.Fatalf("open stats=%+v", base.Stats)
	}
	if base.Stats.BytesRead != int64(len(result.Bytes)) || base.Stats.BytesValidated != int64(len(result.Bytes)) {
		t.Fatalf("read/validated bytes=%d/%d want %d", base.Stats.BytesRead, base.Stats.BytesValidated, len(result.Bytes))
	}
	if base.Stats.BytesDecoded >= int64(len(result.Bytes)) {
		t.Fatalf("decoded bytes=%d want below asset bytes=%d", base.Stats.BytesDecoded, len(result.Bytes))
	}
	if len(base.Parts[0].Image.Bytes) == 0 || &base.Parts[0].Image.Bytes[0] != &base.Bytes()[base.Parts[0].Offset] {
		t.Fatalf("part image is not a direct view of mapped base bytes")
	}
}

func TestQueryReadyBaseGenerationVariableWidthOpenIsPayloadAllocationIndependent(t *testing.T) {
	const (
		rows        = 4096
		bytesPerRow = 1024
		listPerRow  = 16
		openRuns    = 3
	)
	identity := queryReadyBaseTestIdentity(49)
	image, payloadBytes := queryReadyBaseVariableWidthImage(t, 709, rows, bytesPerRow, listPerRow)
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 26, Image: image}})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	for range openRuns {
		base, err := OpenQueryReadyBaseGeneration(result.Bytes, identity)
		if err != nil {
			t.Fatalf("OpenQueryReadyBaseGeneration: %v", err)
		}
		wantDecoded := int64(queryReadyBaseHeaderBytes + queryReadyBasePartEntryBytes + image.ManifestBytes + queryReadyBaseStructuralBytes(image))
		if base.Stats.BytesDecoded != wantDecoded || base.Stats.BytesCopied != 0 || base.Stats.WholePartDecodes != 0 || base.Stats.DictionaryConstructions != 0 {
			t.Fatalf("open stats=%+v want decoded=%d with no payload copies/decodes/dictionaries", base.Stats, wantDecoded)
		}
		if base.Stats.BytesRead != int64(len(result.Bytes)) || base.Stats.BytesValidated != int64(len(result.Bytes)) {
			t.Fatalf("read/validated bytes=%d/%d want %d", base.Stats.BytesRead, base.Stats.BytesValidated, len(result.Bytes))
		}
		queryReadyBaseGenerationSink = base
	}
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	allocatedPerOpen := int64(after.TotalAlloc-before.TotalAlloc) / openRuns
	if max := int64(payloadBytes / 4); allocatedPerOpen > max {
		t.Fatalf("variable-width open allocated %d bytes/op for %d payload bytes; want <= %d (bounded metadata only)", allocatedPerOpen, payloadBytes, max)
	}
}

func TestQueryReadyBaseGenerationVariableWidthValidationFailsClosed(t *testing.T) {
	image, _ := queryReadyBaseVariableWidthImage(t, 710, 16, 8, 4)
	for _, tc := range []struct {
		name   string
		column string
		offset int
		value  uint64
		want   string
	}{
		{name: "bytes non-monotonic", column: "opaque", offset: 2, value: 0, want: "before previous"},
		{name: "list final mismatch", column: "neighbors", offset: 16, value: 63, want: "final offset=63 values=64"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := cloneColumnPartImageBytes(image)
			offsetsSection, _, ok := corrupt.columnOffsetsListSections(tc.column)
			if !ok {
				t.Fatalf("missing variable-width sections for %s", tc.column)
			}
			binary.LittleEndian.PutUint64(corrupt.Bytes[offsetsSection.Offset+tc.offset*8:], tc.value)
			queryReadyBaseRewriteLayoutContractChecksum(t, &corrupt, tc.column, crc.Checksum(corrupt.sectionBytes(offsetsSection)))
			if err := validateQueryReadyBasePartStructures(corrupt); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validateQueryReadyBasePartStructures err=%v want containing %q", err, tc.want)
			}
		})
	}

	t.Run("bytes block boundary mismatch", func(t *testing.T) {
		boundaryImage, _ := queryReadyBaseVariableWidthImage(t, 711, 1024, 8, 1)
		corrupt := cloneColumnPartImageBytes(boundaryImage)
		offsetsSection, _, ok := corrupt.columnOffsetsListSections("opaque")
		if !ok {
			t.Fatal("missing bytes sections")
		}
		binary.LittleEndian.PutUint64(corrupt.Bytes[offsetsSection.Offset+512*8:], 512*8-1)
		queryReadyBaseRewriteLayoutContractChecksum(t, &corrupt, "opaque", crc.Checksum(corrupt.sectionBytes(offsetsSection)))
		if err := validateQueryReadyBasePartStructures(corrupt); err == nil || !strings.Contains(err.Error(), "block 0 stored bytes") {
			t.Fatalf("validateQueryReadyBasePartStructures err=%v want block-boundary rejection", err)
		}
	})
}

func TestQueryReadyBaseGenerationPreservesNullableAndDictionaryDomains(t *testing.T) {
	opts := transplantTestOptions(nil)
	opts.Columns[2].Encoding = EncodingNullableInt64
	batch := transplantTestBatch()
	batch.Nulls = map[string][]bool{"value": {false, true, false, false, true, false}}
	part := mustTransplantPart(t, 707, opts, batch)
	image := mustTransplantImage(t, part)
	identity := queryReadyBaseTestIdentity(46)
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 24, Image: image}})
	if err != nil {
		t.Fatalf("build base: %v", err)
	}
	base, err := OpenQueryReadyBaseGeneration(result.Bytes, identity)
	if err != nil {
		t.Fatalf("open base: %v", err)
	}
	reopened, err := ColumnPartFromImage(base.Parts[0].Image)
	if err != nil {
		t.Fatalf("reopen part: %v", err)
	}
	if got := reopened.Options.Columns[3].Cardinality; got != 3 {
		t.Fatalf("dictionary cardinality=%d want 3", got)
	}
	if got := reopened.Options.Columns[2].Name; got != "value" {
		t.Fatalf("nullable column=%q", got)
	}
	block := reopened.Columns["value"].Blocks[0].Granule
	values, nulls, _, err := new(GranuleReader).DecodeNullableInt64(block)
	if err != nil {
		t.Fatalf("DecodeNullableInt64: %v", err)
	}
	if len(values) != len(nulls) || !slices.Equal(nulls, []bool{true, false}) {
		t.Fatalf("nullable values/nulls=%v/%v", values, nulls)
	}
}

func BenchmarkQueryReadyBaseGenerationBuild(b *testing.B) {
	identity := queryReadyBaseTestIdentity(100)
	image := queryReadyBaseBenchmarkImage(b, 1001, queryReadyBaseBenchmarkRows(b))
	input := []QueryReadyBasePartInput{{SourceGeneration: 99, Image: image}}
	sample, err := BuildQueryReadyBaseGeneration(identity, input)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(image.Bytes)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, err := BuildQueryReadyBaseGeneration(identity, input)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Bytes) == 0 {
			b.Fatal("empty base")
		}
	}
	b.ReportMetric(float64(len(sample.Bytes)), "asset-bytes")
	b.ReportMetric(float64(len(sample.Bytes)-len(image.Bytes)), "overhead-bytes")
	b.ReportMetric(float64(sample.Stats.BytesCopied), "copied-bytes/op")
	b.ReportMetric(float64(sample.Stats.BytesHashed), "hashed-bytes/op")
	b.ReportMetric(float64(sample.Stats.BytesChecksummed), "checksummed-bytes/op")
}

func BenchmarkQueryReadyBaseGenerationOpen(b *testing.B) {
	identity := queryReadyBaseTestIdentity(101)
	image := queryReadyBaseBenchmarkImage(b, 1002, queryReadyBaseBenchmarkRows(b))
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 100, Image: image}})
	if err != nil {
		b.Fatal(err)
	}
	sample, err := OpenQueryReadyBaseGeneration(result.Bytes, identity)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(result.Bytes)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		base, err := OpenQueryReadyBaseGeneration(result.Bytes, identity)
		if err != nil {
			b.Fatal(err)
		}
		if base.Stats.WholePartDecodes != 0 {
			b.Fatalf("whole part decodes=%d", base.Stats.WholePartDecodes)
		}
	}
	b.ReportMetric(float64(sample.Stats.BytesDecoded), "decoded-bytes")
	b.ReportMetric(float64(sample.Stats.BytesValidated), "validated-bytes")
}

func BenchmarkQueryReadyBaseGenerationVariableWidthOpen(b *testing.B) {
	const (
		bytesPerRow = 64
		listPerRow  = 4
	)
	identity := queryReadyBaseTestIdentity(103)
	image, payloadBytes := queryReadyBaseVariableWidthImage(b, 1005, queryReadyBaseBenchmarkRows(b), bytesPerRow, listPerRow)
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 102, Image: image}})
	if err != nil {
		b.Fatal(err)
	}
	sample, err := OpenQueryReadyBaseGeneration(result.Bytes, identity)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(result.Bytes)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		base, err := OpenQueryReadyBaseGeneration(result.Bytes, identity)
		if err != nil {
			b.Fatal(err)
		}
		queryReadyBaseGenerationSink = base
	}
	b.ReportMetric(float64(payloadBytes), "payload-bytes")
	b.ReportMetric(float64(sample.Stats.BytesDecoded), "decoded-bytes")
	b.ReportMetric(float64(sample.Stats.BytesCopied), "copied-bytes")
	b.ReportMetric(float64(sample.Stats.BytesValidated), "validated-bytes")
}

// BenchmarkQueryReadyBaseGenerationLegacyPartOpen is the pre-QRBG comparison:
// parse and reconstruct the complete typed-column part state that callers
// historically prepared before executing a query.
func BenchmarkQueryReadyBaseGenerationLegacyPartOpen(b *testing.B) {
	image := queryReadyBaseBenchmarkImage(b, 1004, queryReadyBaseBenchmarkRows(b))
	b.ReportAllocs()
	b.SetBytes(int64(len(image.Bytes)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		parsed, err := ParseColumnPartImage(image.Bytes)
		if err != nil {
			b.Fatal(err)
		}
		part, err := ColumnPartFromImage(parsed)
		if err != nil {
			b.Fatal(err)
		}
		if part.Descriptor.RowCount == 0 {
			b.Fatal("empty part")
		}
	}
}

func BenchmarkQueryReadyBaseGenerationDirectViewAccess(b *testing.B) {
	identity := queryReadyBaseTestIdentity(102)
	image := queryReadyBaseBenchmarkImage(b, 1003, queryReadyBaseBenchmarkRows(b))
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 101, Image: image}})
	if err != nil {
		b.Fatal(err)
	}
	base, err := OpenQueryReadyBaseGeneration(result.Bytes, identity)
	if err != nil {
		b.Fatal(err)
	}
	var section ColumnPartImageSection
	for _, candidate := range base.Parts[0].Image.Sections {
		if candidate.Kind == ColumnPartImageSectionColumnData {
			section = candidate
			break
		}
	}
	if section.Length == 0 {
		b.Fatal("missing column data section")
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink byte
	for i := 0; i < b.N; i++ {
		view := base.Parts[0].Image.sectionBytes(section)
		sink ^= view[len(view)-1]
	}
	if sink == 0xff {
		b.Log(sink)
	}
}

func queryReadyBaseBenchmarkImage(tb testing.TB, partID uint64, rows int) ColumnPartImage {
	tb.Helper()
	opts := transplantTestOptions(nil)
	opts.PartPolicy.RowsPerGranule = 8192
	part, err := BuildColumnPart(partID, opts, transplantConstantBatch(rows, 42))
	if err != nil {
		tb.Fatalf("BuildColumnPart: %v", err)
	}
	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{Dictionaries: map[string]map[string]int64{
		"kind_code": {"user": 0, "reply": 1, "system": 2},
	}})
	if err != nil {
		tb.Fatalf("BuildColumnPartImage: %v", err)
	}
	return image
}

func queryReadyBaseVariableWidthImage(tb testing.TB, partID uint64, rows, bytesPerRow, listPerRow int) (ColumnPartImage, int) {
	tb.Helper()
	ids := make([]int64, rows)
	byteOffsets := make([]uint64, rows+1)
	byteValues := make([]byte, rows*bytesPerRow)
	listOffsets := make([]uint64, rows+1)
	listValues := make([]uint32, rows*listPerRow)
	for row := 0; row < rows; row++ {
		ids[row] = int64(row)
		byteOffsets[row+1] = uint64((row + 1) * bytesPerRow)
		listOffsets[row+1] = uint64((row + 1) * listPerRow)
		for i := row * bytesPerRow; i < (row+1)*bytesPerRow; i++ {
			byteValues[i] = byte(row + i)
		}
		for i := row * listPerRow; i < (row+1)*listPerRow; i++ {
			listValues[i] = uint32(row + i)
		}
	}
	part, err := BuildColumnPart(partID, Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionNone, CompressionSet: true, StatsDisabled: true},
			{Name: "opaque", Type: ColumnTypeBytes, Encoding: EncodingRawBytesOffsets, Compression: CompressionNone, CompressionSet: true},
			{Name: "neighbors", Type: ColumnTypeAdjacencyList, Encoding: EncodingRawUint32OffsetsList, Compression: CompressionNone, CompressionSet: true},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: 512, DefaultCodecBlockRows: 512},
		Compression:       ColumnCompressionPolicy{Default: CompressionNone},
	}, Batch{
		Rows:    rows,
		Columns: map[string][]int64{"id": ids},
		BytesColumns: map[string]RawBytesOffsets{
			"opaque": {Rows: rows, Offsets: byteOffsets, Values: byteValues},
		},
		Uint32OffsetsLists: map[string]RawUint32OffsetsList{
			"neighbors": {Rows: rows, Offsets: listOffsets, Values: listValues},
		},
	})
	if err != nil {
		tb.Fatalf("BuildColumnPart: %v", err)
	}
	image, err := BuildColumnPartImage(part, ColumnPartImageOptions{LayoutLogicalTypes: map[string]string{
		"id": "int64", "opaque": "bytes", "neighbors": "adjacency_list",
	}})
	if err != nil {
		tb.Fatalf("BuildColumnPartImage: %v", err)
	}
	payloadBytes := len(byteOffsets)*8 + len(byteValues) + len(listOffsets)*8 + len(listValues)*4
	return image, payloadBytes
}

func queryReadyBaseRewriteLayoutContractChecksum(tb testing.TB, image *ColumnPartImage, column string, checksum uint32) {
	tb.Helper()
	section, err := image.LayoutContractSection()
	if err != nil {
		tb.Fatalf("LayoutContractSection: %v", err)
	}
	contract, err := DecodeColumnPartLayoutContract(image.sectionBytes(section))
	if err != nil {
		tb.Fatalf("DecodeColumnPartLayoutContract: %v", err)
	}
	found := false
	for i := range contract.Columns {
		if contract.Columns[i].Name == column {
			contract.Columns[i].OffsetsSection.Checksum = checksum
			found = true
			break
		}
	}
	if !found {
		tb.Fatalf("layout contract missing column %s", column)
	}
	var enc columnPartImageEncoder
	enc.u16(contract.Version)
	enc.u16(0)
	enc.u64(contract.PartID)
	enc.i64(int64(contract.Rows))
	enc.u16(contract.ImageVersion)
	enc.u16(0)
	enc.i64(int64(contract.ManifestBytes))
	encodeColumnPartLayoutContractSection(&enc, contract.Descriptor)
	enc.u32(uint32(len(contract.Columns)))
	for _, contractColumn := range contract.Columns {
		if err := encodeColumnPartLayoutContractColumn(&enc, contractColumn); err != nil {
			tb.Fatalf("encode layout contract column %s: %v", contractColumn.Name, err)
		}
	}
	raw := enc.bytes()
	if len(raw) != section.Length {
		tb.Fatalf("rewritten layout contract bytes=%d want %d", len(raw), section.Length)
	}
	copy(image.Bytes[section.Offset:section.Offset+section.Length], raw)
}

func queryReadyBaseBenchmarkRows(tb testing.TB) int {
	tb.Helper()
	const defaultRows = 1 << 15
	raw := os.Getenv("TREEDB_QUERY_READY_BASE_BENCH_ROWS")
	if raw == "" {
		return defaultRows
	}
	rows, err := strconv.Atoi(raw)
	if err != nil || rows <= 0 {
		tb.Fatalf("TREEDB_QUERY_READY_BASE_BENCH_ROWS=%q must be a positive integer", raw)
	}
	return rows
}

func queryReadyBaseTestIdentity(generation uint64) QueryReadyBaseIdentity {
	return QueryReadyBaseIdentity{Generation: generation, SchemaHash: sha256.Sum256([]byte("schema-v1"))}
}

func queryReadyBaseCorruptLastByte(data []byte) []byte {
	out := slices.Clone(data)
	out[len(out)-1] ^= 0xff
	return out
}

func queryReadyBaseCorruptByte(data []byte, offset int) []byte {
	out := slices.Clone(data)
	out[offset] ^= 0xff
	return out
}

func queryReadyBaseReplaceFinalPartWithShorterImage(tb testing.TB, data []byte, image ColumnPartImage) []byte {
	tb.Helper()
	out := slices.Clone(data)
	partCount := int(binary.LittleEndian.Uint32(out[48:52]))
	if partCount == 0 {
		tb.Fatal("cannot shorten empty query-ready base")
	}
	entryOffset := queryReadyBaseHeaderBytes + (partCount-1)*queryReadyBasePartEntryBytes
	entry := out[entryOffset : entryOffset+queryReadyBasePartEntryBytes]
	partOffset := int(binary.LittleEndian.Uint64(entry[16:24]))
	oldPartLength := int(binary.LittleEndian.Uint64(entry[24:32]))
	if len(image.Bytes) >= oldPartLength {
		tb.Fatalf("replacement image bytes=%d must be shorter than final part=%d", len(image.Bytes), oldPartLength)
	}
	copy(out[partOffset:], image.Bytes)
	binary.LittleEndian.PutUint64(entry[24:32], uint64(len(image.Bytes)))
	binary.LittleEndian.PutUint64(entry[32:40], uint64(image.Rows))
	binary.LittleEndian.PutUint64(entry[40:48], uint64(image.ManifestBytes))
	checksum := queryReadyBasePartChecksum(out[partOffset : partOffset+len(image.Bytes)])
	copy(entry[48:80], checksum[:])
	tableEnd := queryReadyBaseHeaderBytes + partCount*queryReadyBasePartEntryBytes
	tableChecksum := crc32.Checksum(out[queryReadyBaseHeaderBytes:tableEnd], queryReadyBaseCRCTable)
	binary.LittleEndian.PutUint32(out[56:60], tableChecksum)
	binary.LittleEndian.PutUint32(out[52:56], queryReadyBaseHeaderChecksum(out[:queryReadyBaseHeaderBytes]))
	return out
}

var queryReadyBaseGenerationSink *QueryReadyBaseGeneration

func TestQueryReadyStreamingPlanReservesGlobalDictMergeWorkspace(t *testing.T) {
	plan := &QueryReadyBaseStreamingPlan{
		parts:              make([]queryReadyBaseStreamingPart, 64),
		totalBytes:         10 << 20,
		maxLiveBytes:       512 << 10,
		maxGlobalDictBytes: 12 << 20,
		emitWorkers:        1,
	}
	peak, err := plan.EstimatedPeakBytes()
	if err != nil {
		t.Fatalf("EstimatedPeakBytes: %v", err)
	}
	minExpected := plan.OutputBytes() + int64(plan.maxGlobalDictBytes)*QueryReadyGlobalDictMergeWorkspaceMultiplier
	if peak < minExpected {
		t.Fatalf("EstimatedPeakBytes=%d < minExpected=%d (global dict merge workspace not reserved)", peak, minExpected)
	}
}

func TestQueryReadyBaseGenerationRejectsBitFlipsAndLegacyVersion(t *testing.T) {
	identity := queryReadyBaseTestIdentity(51)
	image := mustTransplantImage(t, mustTransplantPart(t, 721, transplantTestOptions(nil), transplantTestBatch()))
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{{SourceGeneration: 30, Image: image}})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	entry := result.Bytes[queryReadyBaseHeaderBytes : queryReadyBaseHeaderBytes+queryReadyBasePartEntryBytes]
	partOffset := int(binary.LittleEndian.Uint64(entry[16:24]))
	partLength := int(binary.LittleEndian.Uint64(entry[24:32]))
	execOffset := int(binary.LittleEndian.Uint64(entry[96:104]))
	execLength := int(binary.LittleEndian.Uint64(entry[104:112]))

	t.Run("part payload single-bit flip", func(t *testing.T) {
		corrupt := slices.Clone(result.Bytes)
		corrupt[partOffset+partLength/2] ^= 0x01
		if _, err := OpenQueryReadyBaseGeneration(corrupt, identity); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("part bit-flip err=%v want checksum error", err)
		}
	})

	t.Run("execution payload single-bit flip", func(t *testing.T) {
		corrupt := slices.Clone(result.Bytes)
		corrupt[execOffset+execLength/2] ^= 0x01
		if _, err := OpenQueryReadyBaseGeneration(corrupt, identity); err == nil || !strings.Contains(err.Error(), "execution checksum") {
			t.Fatalf("execution bit-flip err=%v want execution checksum error", err)
		}
	})

	t.Run("nonzero reserved checksum bytes", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			off  int
		}{
			{name: "image checksum reserved", off: queryReadyBaseHeaderBytes + 64},
			{name: "execution checksum reserved", off: queryReadyBaseHeaderBytes + 128},
		} {
			t.Run(tc.name, func(t *testing.T) {
				corrupt := slices.Clone(result.Bytes)
				corrupt[tc.off] = 1
				tableEnd := queryReadyBaseHeaderBytes + queryReadyBasePartEntryBytes
				binary.LittleEndian.PutUint32(corrupt[56:60], crc32.Checksum(corrupt[queryReadyBaseHeaderBytes:tableEnd], queryReadyBaseCRCTable))
				binary.LittleEndian.PutUint32(corrupt[52:56], queryReadyBaseHeaderChecksum(corrupt[:queryReadyBaseHeaderBytes]))
				if _, err := OpenQueryReadyBaseGeneration(corrupt, identity); err == nil || !strings.Contains(err.Error(), "reserved entry bytes") {
					t.Fatalf("%s err=%v want reserved entry bytes error", tc.name, err)
				}
			})
		}
	})

	t.Run("legacy v4 version rejected", func(t *testing.T) {
		legacy := slices.Clone(result.Bytes)
		binary.LittleEndian.PutUint16(legacy[4:6], 4)
		binary.LittleEndian.PutUint32(legacy[52:56], queryReadyBaseHeaderChecksum(legacy[:queryReadyBaseHeaderBytes]))
		if _, err := OpenQueryReadyBaseGeneration(legacy, identity); err == nil || !strings.Contains(err.Error(), "unsupported query-ready base version 4") {
			t.Fatalf("legacy v4 err=%v want unsupported version 4", err)
		}
	})
}

func TestValidateQueryReadyBasePartStructuresVerifiedSkipsCRCOnly(t *testing.T) {
	image, _ := queryReadyBaseVariableWidthImage(t, 722, 16, 8, 4)

	t.Run("skips section crc32 while full validator rejects", func(t *testing.T) {
		corrupt := cloneColumnPartImageBytes(image)
		_, valuesSection, ok := corrupt.columnOffsetsListSections("opaque")
		if !ok || valuesSection.Length == 0 {
			t.Fatal("missing opaque values section")
		}
		corrupt.Bytes[valuesSection.Offset] ^= 0x01
		if err := validateQueryReadyBasePartStructures(corrupt); err == nil || !strings.Contains(err.Error(), "checksum=") {
			t.Fatalf("validateQueryReadyBasePartStructures err=%v want section checksum mismatch", err)
		}
		if err := validateQueryReadyBasePartStructuresVerified(corrupt); err != nil {
			t.Fatalf("validateQueryReadyBasePartStructuresVerified unexpected err=%v", err)
		}
	})

	t.Run("still enforces structural invariants", func(t *testing.T) {
		corrupt := cloneColumnPartImageBytes(image)
		offsetsSection, _, ok := corrupt.columnOffsetsListSections("opaque")
		if !ok {
			t.Fatal("missing opaque offsets section")
		}
		binary.LittleEndian.PutUint64(corrupt.Bytes[offsetsSection.Offset+2*8:], 0)
		if err := validateQueryReadyBasePartStructuresVerified(corrupt); err == nil || !strings.Contains(err.Error(), "before previous") {
			t.Fatalf("validateQueryReadyBasePartStructuresVerified err=%v want non-monotonic offset rejection", err)
		}
	})
}

func TestParallelCRC32CMatchesStandard(t *testing.T) {
	const maxLen = 12<<20 + 777
	buf := make([]byte, maxLen)
	// Deterministic non-trivial pattern covering all byte values.
	var state uint64 = 0x9e3779b97f4a7c15
	for i := range buf {
		state ^= state >> 12
		state ^= state << 25
		state ^= state >> 27
		buf[i] = byte((state * 0x2545f4914f6cdd1d) >> 56)
	}

	lengths := []int{0, 1, 7, 1024, 4<<20 - 1, 4 << 20, 4<<20 + 13, 12<<20 + 777}
	workerCounts := []int{1, 2, 4, 8}
	for _, n := range lengths {
		data := buf[:n]
		want := crc32.Checksum(data, queryReadyBaseCRCTable)
		for _, w := range workerCounts {
			if got := parallelCRC32C(data, w); got != want {
				t.Fatalf("parallelCRC32C(len=%d, workers=%d)=%08x want %08x", n, w, got, want)
			}
		}
	}

	// Direct crc32cCombine edge cases.
	sample := buf[:4096+37]
	wantFull := crc32.Checksum(sample, queryReadyBaseCRCTable)
	for _, split := range []int{0, 1, 7, 63, 64, 513, len(sample) - 1, len(sample)} {
		c1 := crc32.Checksum(sample[:split], queryReadyBaseCRCTable)
		c2 := crc32.Checksum(sample[split:], queryReadyBaseCRCTable)
		if got := crc32cCombine(c1, c2, int64(len(sample)-split)); got != wantFull {
			t.Fatalf("crc32cCombine(split=%d)=%08x want %08x", split, got, wantFull)
		}
	}
}

func buildSyntheticPersistedGlobalDictView(numParts int, partSizes []int, numValues int) (queryReadyPersistedGlobalDictView, [][]int) {
	totalRemaps := 0
	for _, sz := range partSizes {
		totalRemaps += sz
	}
	partOffs := make([]byte, (numParts+1)*4)
	remaps := make([]byte, totalRemaps*4)
	expected := make([][]int, numParts)
	off := 0
	for p := 0; p < numParts; p++ {
		binary.LittleEndian.PutUint32(partOffs[p*4:], uint32(off))
		sz := partSizes[p]
		exp := make([]int, sz)
		for i := 0; i < sz; i++ {
			val := (p*131 + i*7) % numValues
			if i%97 == 0 {
				val = -1
			}
			exp[i] = val
			binary.LittleEndian.PutUint32(remaps[(off+i)*4:], uint32(int32(val)))
		}
		expected[p] = exp
		off += sz
	}
	binary.LittleEndian.PutUint32(partOffs[numParts*4:], uint32(off))
	return queryReadyPersistedGlobalDictView{
		name:        "did",
		emptyGlobal: -1,
		numValues:   numValues,
		numParts:    numParts,
		partOffs:    partOffs,
		remaps:      remaps,
	}, expected
}

func TestMaterializePersistedQueryReadyDomainParallel(t *testing.T) {
	t.Run("multi-part parallel", func(t *testing.T) {
		// 16 parts including an empty part, total > 65536 remaps, numValues > 4096 (lazy persisted path).
		sizes := make([]int, 16)
		for i := range sizes {
			if i == 5 {
				sizes[i] = 0
			} else {
				sizes[i] = 5000 + i*137
			}
		}
		view, expected := buildSyntheticPersistedGlobalDictView(len(sizes), sizes, 10000)
		dom, err := materializePersistedQueryReadyDomain(view, len(sizes), nil, false)
		if err != nil {
			t.Fatalf("materializePersistedQueryReadyDomain: %v", err)
		}
		if dom.persisted == nil {
			t.Fatalf("expected lazy persisted view for numValues=%d", view.numValues)
		}
		if len(dom.byPart) != len(expected) {
			t.Fatalf("len(byPart)=%d want %d", len(dom.byPart), len(expected))
		}
		for p := range expected {
			if !slices.Equal(dom.byPart[p], expected[p]) {
				t.Fatalf("part[%d] remap mismatch (len=%d want %d)", p, len(dom.byPart[p]), len(expected[p]))
			}
		}
	})

	t.Run("few-part chunked parallel", func(t *testing.T) {
		sizes := []int{40000, 45000}
		view, expected := buildSyntheticPersistedGlobalDictView(len(sizes), sizes, 10000)
		dom, err := materializePersistedQueryReadyDomain(view, len(sizes), nil, false)
		if err != nil {
			t.Fatalf("materializePersistedQueryReadyDomain: %v", err)
		}
		for p := range expected {
			if !slices.Equal(dom.byPart[p], expected[p]) {
				t.Fatalf("part[%d] remap mismatch", p)
			}
		}
	})

	t.Run("invalid partOffs rejected", func(t *testing.T) {
		sizes := []int{20000, 20000, 20000, 20000}
		view, _ := buildSyntheticPersistedGlobalDictView(len(sizes), sizes, 10000)
		// Corrupt part 2 end offset to exceed remapsCount.
		binary.LittleEndian.PutUint32(view.partOffs[3*4:], 999999)
		if _, err := materializePersistedQueryReadyDomain(view, len(sizes), nil, false); err == nil || !strings.Contains(err.Error(), "invalid part[2] remap range") {
			t.Fatalf("err=%v want invalid part[2] remap range", err)
		}
	})
}

func BenchmarkParallelCRC32C(b *testing.B) {
	const size = 16 << 20
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i*31 + 7)
	}
	want := crc32.Checksum(data, queryReadyBaseCRCTable)

	b.Run("standard", func(b *testing.B) {
		b.SetBytes(size)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if got := crc32.Checksum(data, queryReadyBaseCRCTable); got != want {
				b.Fatalf("got=%08x want=%08x", got, want)
			}
		}
	})

	for _, w := range []int{1, runtime.GOMAXPROCS(0)} {
		workers := w
		b.Run("workers_"+strconv.Itoa(workers), func(b *testing.B) {
			b.SetBytes(size)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if got := parallelCRC32C(data, workers); got != want {
					b.Fatalf("got=%08x want=%08x", got, want)
				}
			}
		})
	}
}

func BenchmarkMaterializePersistedQueryReadyDomain(b *testing.B) {
	const (
		numParts     = 197
		remapsPerPrt = 40000
		numValues    = 100000
	)
	sizes := make([]int, numParts)
	for i := range sizes {
		sizes[i] = remapsPerPrt
	}
	view, _ := buildSyntheticPersistedGlobalDictView(numParts, sizes, numValues)
	b.SetBytes(int64(len(view.remaps)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dom, err := materializePersistedQueryReadyDomain(view, numParts, nil, false)
		if err != nil {
			b.Fatal(err)
		}
		if len(dom.byPart) != numParts {
			b.Fatalf("len(byPart)=%d", len(dom.byPart))
		}
	}
}

func TestQueryReadyBaseGenerationOpenOptions_VerifyVsSkipPayloadChecksums(t *testing.T) {
	identity := queryReadyBaseTestIdentity(61)
	img1 := mustTransplantImage(t, mustTransplantPart(t, 801, transplantTestOptions(nil), transplantTestBatch()))
	img2 := mustTransplantImage(t, mustTransplantPart(t, 802, transplantTestOptions(nil), transplantTestBatch()))
	result, err := BuildQueryReadyBaseGeneration(identity, []QueryReadyBasePartInput{
		{SourceGeneration: 30, Image: img1},
		{SourceGeneration: 31, Image: img2},
	})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	gdOffset := int(binary.LittleEndian.Uint64(result.Bytes[80:88]))
	gdLength := int(binary.LittleEndian.Uint64(result.Bytes[88:96]))
	if gdLength == 0 {
		t.Fatal("expected non-empty persisted global dictionary section")
	}
	entry := result.Bytes[queryReadyBaseHeaderBytes : queryReadyBaseHeaderBytes+queryReadyBasePartEntryBytes]
	partOffset := int(binary.LittleEndian.Uint64(entry[16:24]))
	partLength := int(binary.LittleEndian.Uint64(entry[24:32]))
	execOffset := int(binary.LittleEndian.Uint64(entry[96:104]))
	execLength := int(binary.LittleEndian.Uint64(entry[104:112]))

	verified, err := OpenQueryReadyBaseGenerationWithOptions(result.Bytes, identity, QueryReadyBaseOpenOptions{})
	if err != nil {
		t.Fatalf("OpenQueryReadyBaseGenerationWithOptions(verify): %v", err)
	}
	defer func() { _ = verified.Close() }()
	if verified.Stats.BytesValidated != int64(len(result.Bytes)) {
		t.Fatalf("verify BytesValidated=%d want %d", verified.Stats.BytesValidated, len(result.Bytes))
	}

	skipped, err := OpenQueryReadyBaseGenerationWithOptions(result.Bytes, identity, QueryReadyBaseOpenOptions{SkipPayloadChecksums: true})
	if err != nil {
		t.Fatalf("OpenQueryReadyBaseGenerationWithOptions(skip): %v", err)
	}
	defer func() { _ = skipped.Close() }()
	wantHeaderAndTable := int64(queryReadyBaseHeaderBytes + 2*queryReadyBasePartEntryBytes)
	if skipped.Stats.BytesValidated != wantHeaderAndTable {
		t.Fatalf("skip BytesValidated=%d want header+table=%d", skipped.Stats.BytesValidated, wantHeaderAndTable)
	}
	if len(skipped.Parts) != len(verified.Parts) || skipped.Stats.Rows != verified.Stats.Rows || len(skipped.GlobalDicts) != len(verified.GlobalDicts) {
		t.Fatalf("skip view mismatch: parts=%d/%d rows=%d/%d dicts=%d/%d",
			len(skipped.Parts), len(verified.Parts), skipped.Stats.Rows, verified.Stats.Rows, len(skipped.GlobalDicts), len(verified.GlobalDicts))
	}

	t.Run("default Verify rejects payload, execution, and globalDict corruption", func(t *testing.T) {
		corruptPart := slices.Clone(result.Bytes)
		corruptPart[partOffset+partLength-1] ^= 0x01
		if _, err := OpenQueryReadyBaseGeneration(corruptPart, identity); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("part payload corruption err=%v want checksum error", err)
		}

		corruptExec := slices.Clone(result.Bytes)
		corruptExec[execOffset+execLength-1] ^= 0x01
		if _, err := OpenQueryReadyBaseGeneration(corruptExec, identity); err == nil || !strings.Contains(err.Error(), "execution checksum") {
			t.Fatalf("execution payload corruption err=%v want execution checksum error", err)
		}

		corruptGD := slices.Clone(result.Bytes)
		corruptGD[gdOffset+gdLength-1] ^= 0x01
		if _, err := OpenQueryReadyBaseGeneration(corruptGD, identity); err == nil || !strings.Contains(err.Error(), "global dict checksum") {
			t.Fatalf("global dict corruption err=%v want global dict checksum error", err)
		}
	})

	t.Run("SkipPayloadChecksums still rejects header, table, magic, version, and identity errors", func(t *testing.T) {
		opts := QueryReadyBaseOpenOptions{SkipPayloadChecksums: true}

		corruptHeader := slices.Clone(result.Bytes)
		corruptHeader[52] ^= 0x01
		if _, err := OpenQueryReadyBaseGenerationWithOptions(corruptHeader, identity, opts); err == nil || !strings.Contains(err.Error(), "header checksum") {
			t.Fatalf("header corruption err=%v want header checksum error", err)
		}

		corruptTable := slices.Clone(result.Bytes)
		corruptTable[queryReadyBaseHeaderBytes+2] ^= 0x01
		if _, err := OpenQueryReadyBaseGenerationWithOptions(corruptTable, identity, opts); err == nil || !strings.Contains(err.Error(), "table checksum") {
			t.Fatalf("table corruption err=%v want table checksum error", err)
		}

		badMagic := slices.Clone(result.Bytes)
		badMagic[0] ^= 0xff
		if _, err := OpenQueryReadyBaseGenerationWithOptions(badMagic, identity, opts); err == nil || !strings.Contains(err.Error(), "magic") {
			t.Fatalf("bad magic err=%v want magic error", err)
		}

		badVersion := slices.Clone(result.Bytes)
		binary.LittleEndian.PutUint16(badVersion[4:6], queryReadyBaseVersion-1)
		binary.LittleEndian.PutUint32(badVersion[52:56], queryReadyBaseHeaderChecksum(badVersion[:queryReadyBaseHeaderBytes]))
		if _, err := OpenQueryReadyBaseGenerationWithOptions(badVersion, identity, opts); err == nil || !strings.Contains(err.Error(), "version") {
			t.Fatalf("bad version err=%v want version error", err)
		}

		wrongGen := identity
		wrongGen.Generation++
		if _, err := OpenQueryReadyBaseGenerationWithOptions(result.Bytes, wrongGen, opts); err == nil || !strings.Contains(err.Error(), "generation") {
			t.Fatalf("wrong generation err=%v want generation error", err)
		}

		wrongSchema := identity
		wrongSchema.SchemaHash[0] ^= 0xff
		if _, err := OpenQueryReadyBaseGenerationWithOptions(result.Bytes, wrongSchema, opts); err == nil || !strings.Contains(err.Error(), "schema") {
			t.Fatalf("wrong schema err=%v want schema error", err)
		}
	})

	if queryReadyBaseMmapSupported() {
		t.Run("file open with SkipPayloadChecksums", func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "base.qrbg")
			if err := os.WriteFile(path, result.Bytes, 0o600); err != nil {
				t.Fatal(err)
			}
			opened, err := OpenQueryReadyBaseGenerationFileWithOptions(path, identity, QueryReadyBaseOpenOptions{SkipPayloadChecksums: true})
			if err != nil {
				t.Fatalf("OpenQueryReadyBaseGenerationFileWithOptions: %v", err)
			}
			defer func() { _ = opened.Close() }()
			if !opened.Stats.Mapped || opened.Stats.BytesValidated != wantHeaderAndTable {
				t.Fatalf("file skip stats=%+v want mapped=true BytesValidated=%d", opened.Stats, wantHeaderAndTable)
			}
		})
	}
}

func BenchmarkQueryReadyBaseGenerationOpen_VerifyVsSkipChecksums(b *testing.B) {
	const (
		partCount   = 8
		rowsPerPart = 16384
	)
	identity := queryReadyBaseTestIdentity(6182)
	inputs := make([]QueryReadyBasePartInput, partCount)
	for p := 0; p < partCount; p++ {
		img := queryReadyBaseBenchmarkImage(b, uint64(900+p), rowsPerPart)
		inputs[p] = QueryReadyBasePartInput{SourceGeneration: uint64(p + 1), Image: img}
	}
	built, err := BuildQueryReadyBaseGeneration(identity, inputs)
	if err != nil {
		b.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	data := built.Bytes

	for _, tc := range []struct {
		name string
		opts QueryReadyBaseOpenOptions
	}{
		{name: "verify", opts: QueryReadyBaseOpenOptions{SkipPayloadChecksums: false}},
		{name: "skip_checksums", opts: QueryReadyBaseOpenOptions{SkipPayloadChecksums: true}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				opened, err := OpenQueryReadyBaseGenerationWithOptions(data, identity, tc.opts)
				if err != nil {
					b.Fatalf("open: %v", err)
				}
				queryReadyBaseGenerationSink = opened
			}
		})
	}
}
