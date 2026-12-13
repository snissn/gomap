package typedcolumn

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/zeebo/xxh3"
)

// Query-ready base generation images are rebuildable, non-authoritative
// derived assets. They deliberately do not participate in WAL, root
// publication, recovery selection, or garbage collection.
const (
	queryReadyBaseMagic            = uint32(0x47425251) // "QRBG", little-endian.
	queryReadyBaseVersion          = uint16(5)
	queryReadyBaseHeaderBytes      = 128
	queryReadyBasePartEntryBytes   = 144
	queryReadyBasePayloadAlignment = 4096
)

// queryReadyBasePartChecksum computes the 128-bit XXH3 integrity digest stored
// in the first 16 bytes of a 32-byte QRBG v5 checksum field (with bytes [16:32]
// zeroed). QRBG assets are rebuildable, non-authoritative local caches, so
// SIMD-accelerated 128-bit integrity checking avoids the cold-open SHA-256 CPU
// bottleneck while preserving fail-closed corruption detection.
func queryReadyBasePartChecksum(data []byte) [sha256.Size]byte {
	var out [sha256.Size]byte
	h := xxh3.Hash128(data)
	binary.BigEndian.PutUint64(out[0:8], h.Hi)
	binary.BigEndian.PutUint64(out[8:16], h.Lo)
	return out
}

// QueryReadyBaseIdentity binds a rebuildable image to the collection schema
// and snapshot generation from which its visible typed-column parts were
// selected.
type QueryReadyBaseIdentity struct {
	Generation uint64
	SchemaHash [sha256.Size]byte
}

// QueryReadyPrimaryIDMode records how a part's encoded row-locator primary IDs
// map into the logical identity domain shared by a base-plus-delta reader.
// Preserve retains the encoded IDs. DensePartLocal translates a validated
// zero-based dense part-local domain by PrimaryIDBase.
type QueryReadyPrimaryIDMode uint8

const (
	QueryReadyPrimaryIDPreserve QueryReadyPrimaryIDMode = iota
	QueryReadyPrimaryIDDensePartLocal
)

// QueryReadyBasePartInput is one snapshot-visible typed-column part. Build
// sorts inputs by source generation and part ID, so caller iteration order is
// not encoded into the durable image.
type QueryReadyBasePartInput struct {
	SourceGeneration uint64
	Image            ColumnPartImage
	PrimaryIDMode    QueryReadyPrimaryIDMode
	PrimaryIDBase    int64
}

// QueryReadyBaseDependency is the complete rebuild dependency for one embedded
// immutable typed-column image.
type QueryReadyBaseDependency struct {
	SourceGeneration uint64
	PartID           uint64
	Rows             int
	ImageBytes       int
	ImageChecksum    [sha256.Size]byte
	PrimaryIDMode    QueryReadyPrimaryIDMode
	PrimaryIDBase    int64
}

type QueryReadyBaseBuildStats struct {
	Parts                  int
	Rows                   int64
	InputBytes             int64
	OutputBytes            int64
	PeakEncodedBufferBytes int64
	BytesCopied            int64
	BytesHashed            int64
	BytesChecksummed       int64
	ExecutionBytes         int64
	ExecutionColumns       int
	ValidationTime         time.Duration
	BuildTime              time.Duration
}

type QueryReadyBaseBuildResult struct {
	Bytes        []byte
	Dependencies []QueryReadyBaseDependency
	Stats        QueryReadyBaseBuildStats
}

type QueryReadyBaseOpenStats struct {
	Parts                   int
	Rows                    int64
	BytesMapped             int64
	BytesRead               int64
	BytesDecoded            int64
	BytesCopied             int64
	BytesValidated          int64
	WholePartDecodes        int
	DictionaryConstructions int
	ExecutionBytes          int64
	ExecutionColumns        int
	ValidationTime          time.Duration
	OpenTime                time.Duration
	Mapped                  bool
}

type QueryReadyBasePartView struct {
	Dependency QueryReadyBaseDependency
	Offset     int
	Image      ColumnPartImage
	Execution  QueryReadyExecutionPartView
}

// QueryReadyBaseGeneration is a validated read-only view. For file opens, all
// embedded image byte slices point directly into the read-only mapping and are
// valid until Close.
type QueryReadyBaseGeneration struct {
	Identity     QueryReadyBaseIdentity
	Dependencies []QueryReadyBaseDependency
	Parts        []QueryReadyBasePartView
	GlobalDicts  map[string]queryReadyPersistedGlobalDictView
	Stats        QueryReadyBaseOpenStats

	data      []byte
	release   func() error
	closeOnce sync.Once
	closeErr  error
}

func (g *QueryReadyBaseGeneration) Bytes() []byte {
	if g == nil {
		return nil
	}
	return g.data
}

func (g *QueryReadyBaseGeneration) Close() error {
	if g == nil {
		return nil
	}
	g.closeOnce.Do(func() {
		if g.release != nil {
			g.closeErr = g.release()
		}
		g.data = nil
		for i := range g.Parts {
			g.Parts[i].Image.Bytes = nil
			g.Parts[i].Execution = QueryReadyExecutionPartView{}
		}
	})
	return g.closeErr
}

type queryReadyBaseBuildPart struct {
	input             QueryReadyBasePartInput
	parsed            ColumnPartImage
	checksum          [sha256.Size]byte
	offset            int
	execution         []byte
	executionChecksum [sha256.Size]byte
	executionOffset   int
	executionColumns  int
	dependency        QueryReadyBaseDependency
}

type queryReadyBaseBuildPlan struct {
	parts          []queryReadyBaseBuildPart
	payloadOffset  int
	totalBytes     int
	validationTime time.Duration
}

// BuildQueryReadyBaseGeneration validates and embeds an already
// snapshot-visible set of typed-column images. It is deterministic for the
// same identity and logical input set.
func BuildQueryReadyBaseGeneration(identity QueryReadyBaseIdentity, inputs []QueryReadyBasePartInput) (QueryReadyBaseBuildResult, error) {
	started := time.Now()
	plan, err := prepareQueryReadyBaseGeneration(identity, inputs)
	if err != nil {
		return QueryReadyBaseBuildResult{}, err
	}
	var maxGlobalDict int64
	for i := range plan.parts {
		if b := EstimateQueryReadyGlobalDictUpperBound(plan.parts[i].parsed); b > 0 {
			if b <= math.MaxInt64-maxGlobalDict {
				maxGlobalDict += b
			}
		}
	}
	if maxGlobalDict > 0 {
		maxGlobalDict += int64(8 + queryReadyGlobalDictHeader + len(plan.parts)*16 + 256)
	}
	outCap := plan.totalBytes
	if maxGlobalDict > 0 && maxGlobalDict <= int64(math.MaxInt-plan.totalBytes) {
		outCap = plan.totalBytes + int(maxGlobalDict)
	}
	out := make([]byte, plan.totalBytes, outCap)
	result := encodeQueryReadyBaseGeneration(identity, plan, out)
	if len(plan.parts) > 0 {
		partImages := make([]ColumnPartImage, len(plan.parts))
		for i := range plan.parts {
			img := plan.parts[i].parsed
			img.Bytes = result.Bytes[plan.parts[i].offset : plan.parts[i].offset+len(plan.parts[i].input.Image.Bytes)]
			partImages[i] = img
		}
		if globalDictBytes, err := buildQueryReadyGlobalDictSection(partImages); err != nil {
			return QueryReadyBaseBuildResult{}, err
		} else if len(globalDictBytes) > 0 {
			gdOffset, err := queryReadyBaseAlign(len(result.Bytes), queryReadyBasePayloadAlignment)
			if err != nil {
				return QueryReadyBaseBuildResult{}, err
			}
			newTotal := gdOffset + len(globalDictBytes)
			var dst []byte
			if newTotal <= cap(result.Bytes) {
				oldLen := len(result.Bytes)
				dst = result.Bytes[:newTotal]
				clear(dst[oldLen:gdOffset])
				copy(dst[gdOffset:], globalDictBytes)
			} else {
				dst = make([]byte, newTotal)
				copy(dst, result.Bytes)
				copy(dst[gdOffset:], globalDictBytes)
			}
			gdCRC := crc.ChecksumCastagnoli(globalDictBytes)
			binary.LittleEndian.PutUint64(dst[72:80], uint64(len(dst)))
			binary.LittleEndian.PutUint64(dst[80:88], uint64(gdOffset))
			binary.LittleEndian.PutUint64(dst[88:96], uint64(len(globalDictBytes)))
			binary.LittleEndian.PutUint32(dst[96:100], gdCRC)
			clear(dst[100:128])
			binary.LittleEndian.PutUint32(dst[52:56], queryReadyBaseHeaderChecksum(dst[:queryReadyBaseHeaderBytes]))
			result.Bytes = dst
			result.Stats.OutputBytes = int64(len(dst))
		}
	}
	result.Stats.PeakEncodedBufferBytes = int64(len(result.Bytes))
	result.Stats.BuildTime = time.Since(started)
	return result, nil
}

// QueryReadyBaseStreamingPlanner retains only deterministic QRBG layout
// metadata between source passes. It deliberately never retains a source image
// or execution sidecar after Add returns.

// EstimateQueryReadyGlobalDictUpperBound returns a conservative upper bound on
// one part's contribution to the QRBG v4 persisted global dictionary section.
func EstimateQueryReadyGlobalDictUpperBound(image ColumnPartImage) int64 {
	var total int64
	for _, sec := range image.sectionsByKind(ColumnPartImageSectionDictionaries) {
		raw := int64(sec.RawBytes)
		if int64(sec.Length) > raw {
			raw = int64(sec.Length)
		}
		if raw < 0 {
			raw = 0
		}
		if v2Raw, ok := indexedDictionarySectionUncompressedBytes(image, sec); ok && v2Raw > raw {
			raw = v2Raw
		}
		// Each serialized dictionary entry occupies at least 4 bytes (offset/len)
		// in RawBytes, so codeCount*4 <= raw. QRGD stores unique string bytes +
		// 4-byte end offsets (<= raw) plus a 4-byte local-to-global remap per
		// code (<= raw) plus per-column/per-part directory headers.
		total += raw*2 + 256
	}
	return total
}

func indexedDictionarySectionUncompressedBytes(image ColumnPartImage, sec ColumnPartImageSection) (int64, bool) {
	if sec.Encoding != EncodingDictionaryDense || sec.Compression != CompressionNone {
		return 0, false
	}
	if sec.Offset < 0 || sec.Length < dictionaryIndexedHeaderBytes || sec.Offset > len(image.Bytes) || sec.Length > len(image.Bytes)-sec.Offset {
		return 0, false
	}
	payload := image.Bytes[sec.Offset : sec.Offset+sec.Length]
	dec := columnPartImageDecoder{data: payload}
	magic, err := dec.u32()
	if err != nil || magic != dictionaryDenseMagic {
		return 0, false
	}
	version, err := dec.u16()
	if err != nil || version != dictionaryIndexedVersion {
		return 0, false
	}
	reserved, err := dec.u16()
	if err != nil || reserved != 0 {
		return 0, false
	}
	count, err := dec.u32()
	if err != nil {
		return 0, false
	}
	table, err := parseIndexedDictionaryTable(payload, &dec, count)
	if err != nil {
		return 0, false
	}
	total := int64(dec.offset)
	for _, entry := range table {
		if int64(entry.rawLen) > math.MaxInt64-total {
			return math.MaxInt64, true
		}
		total += int64(entry.rawLen)
	}
	return total, true
}

type QueryReadyBaseStreamingPlanner struct {
	identity       QueryReadyBaseIdentity
	parts          []queryReadyBaseStreamingPart
	validationTime time.Duration
	maxEmitWorkers int
}

// SetMaxEmitWorkers bounds the number of concurrent source-image emitters used
// by Emit and accounted for in EstimatedPeakBytes. Values <= 1 run Emit
// sequentially with 1x per-part workspace reservation.
func (p *QueryReadyBaseStreamingPlanner) SetMaxEmitWorkers(workers int) {
	if p == nil {
		return
	}
	if workers < 1 {
		workers = 1
	}
	if workers > 8 {
		workers = 8
	}
	p.maxEmitWorkers = workers
}

type queryReadyBaseStreamingPart struct {
	ordinal           int
	sourceGeneration  uint64
	primaryIDMode     QueryReadyPrimaryIDMode
	primaryIDBase     int64
	partID            uint64
	rows              int
	imageBytes        int
	imageChecksum     [sha256.Size]byte
	executionBytes    int
	executionUpper    int64
	executionChecksum [sha256.Size]byte
	executionColumns  int
	imageOffset       int
	executionOffset   int
	dictUpperBytes    int64
}

// QueryReadyBaseStreamingPlan is a completed two-pass QRBG layout. Its
// methods retain only fixed plan metadata; callers supply each source again to
// Emit so source images and sidecars have bounded lifetimes.
type QueryReadyBaseStreamingPlan struct {
	identity           QueryReadyBaseIdentity
	parts              []queryReadyBaseStreamingPart
	payloadOffset      int
	totalBytes         int
	maxLiveBytes       int64
	maxGlobalDictBytes int
	emitWorkers        int
	validationTime     time.Duration
}

func NewQueryReadyBaseStreamingPlanner(identity QueryReadyBaseIdentity, capacity int) (*QueryReadyBaseStreamingPlanner, error) {
	if err := validateQueryReadyBaseIdentity(identity); err != nil {
		return nil, err
	}
	if capacity < 0 {
		return nil, errors.New("typedcolumn: negative query-ready streaming planner capacity")
	}
	return &QueryReadyBaseStreamingPlanner{identity: identity, parts: make([]queryReadyBaseStreamingPart, 0, capacity)}, nil
}

// Add validates one source and records only its deterministic output metadata.
type QueryReadyBaseInspectedPart struct {
	part           queryReadyBaseStreamingPart
	validationTime time.Duration
}

func (p *QueryReadyBaseStreamingPlanner) InspectPart(input QueryReadyBasePartInput) (QueryReadyBaseInspectedPart, error) {
	if p == nil {
		return QueryReadyBaseInspectedPart{}, errors.New("typedcolumn: nil query-ready streaming planner")
	}
	started := time.Now()
	parsed, execution, executionColumns, err := inspectQueryReadyBasePart(p.identity, input)
	dur := time.Since(started)
	if err != nil {
		return QueryReadyBaseInspectedPart{}, err
	}
	executionUpper, err := EstimateQueryReadyExecutionImageUpperBound(parsed)
	if err != nil {
		return QueryReadyBaseInspectedPart{}, err
	}
	return QueryReadyBaseInspectedPart{
		part: queryReadyBaseStreamingPart{
			sourceGeneration: input.SourceGeneration, primaryIDMode: input.PrimaryIDMode, primaryIDBase: input.PrimaryIDBase,
			partID: parsed.PartID, rows: parsed.Rows, imageBytes: len(input.Image.Bytes), imageChecksum: queryReadyBasePartChecksum(input.Image.Bytes),
			executionBytes: len(execution), executionUpper: executionUpper, executionChecksum: queryReadyBasePartChecksum(execution), executionColumns: executionColumns,
			dictUpperBytes: EstimateQueryReadyGlobalDictUpperBound(parsed),
		},
		validationTime: dur,
	}, nil
}

func (p *QueryReadyBaseStreamingPlanner) AddInspected(inspected QueryReadyBaseInspectedPart) error {
	if p == nil {
		return errors.New("typedcolumn: nil query-ready streaming planner")
	}
	part := inspected.part
	part.ordinal = len(p.parts)
	p.validationTime += inspected.validationTime
	p.parts = append(p.parts, part)
	return nil
}

func (p *QueryReadyBaseStreamingPlanner) Add(input QueryReadyBasePartInput) error {
	inspected, err := p.InspectPart(input)
	if err != nil {
		return err
	}
	return p.AddInspected(inspected)
}

func (p *QueryReadyBaseStreamingPlanner) Finish() (*QueryReadyBaseStreamingPlan, error) {
	if p == nil {
		return nil, errors.New("typedcolumn: nil query-ready streaming planner")
	}
	parts := append([]queryReadyBaseStreamingPart(nil), p.parts...)
	sort.Slice(parts, func(i, j int) bool {
		if parts[i].sourceGeneration != parts[j].sourceGeneration {
			return parts[i].sourceGeneration < parts[j].sourceGeneration
		}
		return parts[i].partID < parts[j].partID
	})
	for i := 1; i < len(parts); i++ {
		if parts[i-1].sourceGeneration == parts[i].sourceGeneration && parts[i-1].partID == parts[i].partID {
			return nil, fmt.Errorf("typedcolumn: query-ready base duplicate dependency generation=%d part_id=%d", parts[i].sourceGeneration, parts[i].partID)
		}
	}
	if len(parts) > math.MaxUint32 || len(parts) > (math.MaxInt-queryReadyBaseHeaderBytes)/queryReadyBasePartEntryBytes {
		return nil, fmt.Errorf("typedcolumn: query-ready base parts=%d exceed format bounds", len(parts))
	}
	payloadOffset, err := queryReadyBaseAlign(queryReadyBaseHeaderBytes+len(parts)*queryReadyBasePartEntryBytes, queryReadyBasePayloadAlignment)
	if err != nil {
		return nil, err
	}
	total := payloadOffset
	var maxLive int64
	for i := range parts {
		total, err = queryReadyBaseAlign(total, columnPartImageSectionAlignment)
		if err != nil || parts[i].imageBytes > math.MaxInt-total {
			return nil, errors.New("typedcolumn: query-ready base image exceeds host size")
		}
		parts[i].imageOffset = total
		total += parts[i].imageBytes
		total, err = queryReadyBaseAlign(total, queryReadyExecutionImagePayloadAlign)
		if err != nil || parts[i].executionBytes > math.MaxInt-total {
			return nil, errors.New("typedcolumn: query-ready execution image exceeds host size")
		}
		parts[i].executionOffset = total
		total += parts[i].executionBytes
		if parts[i].executionUpper < 0 || parts[i].executionUpper > math.MaxInt64/2 || int64(parts[i].imageBytes) > math.MaxInt64-parts[i].executionUpper*2 {
			return nil, errors.New("typedcolumn: query-ready streaming live size overflow")
		}
		live := int64(parts[i].imageBytes) + parts[i].executionUpper*2
		if live > maxLive {
			maxLive = live
		}
	}
	var maxGlobalDict int64
	for i := range parts {
		if parts[i].dictUpperBytes > 0 {
			if parts[i].dictUpperBytes > math.MaxInt64-maxGlobalDict {
				return nil, errors.New("typedcolumn: query-ready global dictionary upper bound overflow")
			}
			maxGlobalDict += parts[i].dictUpperBytes
		}
	}
	if maxGlobalDict > 0 {
		maxGlobalDict += int64(8 + queryReadyGlobalDictHeader + len(parts)*16 + 256)
	}
	if maxGlobalDict > int64(math.MaxInt-total) {
		return nil, errors.New("typedcolumn: query-ready base with global dictionary exceeds host size")
	}
	emitWorkers := p.maxEmitWorkers
	if emitWorkers <= 0 {
		emitWorkers = 1
	}
	if len(parts) < 4 {
		emitWorkers = 1
	} else {
		emitWorkers = min(emitWorkers, runtime.GOMAXPROCS(0), len(parts), 8)
		if emitWorkers < 1 {
			emitWorkers = 1
		}
	}
	return &QueryReadyBaseStreamingPlan{identity: p.identity, parts: parts, payloadOffset: payloadOffset, totalBytes: total, maxLiveBytes: maxLive, maxGlobalDictBytes: int(maxGlobalDict), emitWorkers: emitWorkers, validationTime: p.validationTime}, nil
}

func (p *QueryReadyBaseStreamingPlan) OutputBytes() int64 {
	if p == nil {
		return 0
	}
	return int64(p.totalBytes) + int64(p.maxGlobalDictBytes)
}

// EstimatedPeakBytes covers the final output, one live source image, its
// execution sidecar plus conservative workspace, and fixed/dependency plan
// metadata. It intentionally does not use cumulative source bytes.
func (p *QueryReadyBaseStreamingPlan) EstimatedPeakBytes() (int64, error) {
	if p == nil || p.totalBytes < 0 {
		return 0, errors.New("typedcolumn: invalid query-ready streaming plan")
	}
	const fixedBuildBytes = int64(64 << 10)
	metadata := int64(len(p.parts)) * (1024 + 64)
	if len(p.parts) != 0 && metadata/int64(len(p.parts)) != 1088 {
		return 0, errors.New("typedcolumn: query-ready streaming metadata size overflow")
	}
	emitWorkers := int64(p.emitWorkers)
	if emitWorkers < 1 {
		emitWorkers = 1
	}
	if p.maxLiveBytes > 0 && p.maxLiveBytes > math.MaxInt64/emitWorkers {
		return 0, errors.New("typedcolumn: query-ready streaming live workspace overflow")
	}
	liveWorkspace := p.maxLiveBytes * emitWorkers
	// Global dictionary merge runs sequentially after per-part emission completes
	// and allocates per-shard Go maps, string headers, remap tables, and the
	// encoded QRGD buffer while out remains resident.
	var dictMergeWorkspace int64
	if p.maxGlobalDictBytes > 0 {
		if int64(p.maxGlobalDictBytes) > math.MaxInt64/QueryReadyGlobalDictMergeWorkspaceMultiplier {
			return 0, errors.New("typedcolumn: query-ready streaming global dictionary workspace overflow")
		}
		dictMergeWorkspace = int64(p.maxGlobalDictBytes) * QueryReadyGlobalDictMergeWorkspaceMultiplier
	}
	if liveWorkspace > math.MaxInt64-dictMergeWorkspace {
		return 0, errors.New("typedcolumn: query-ready streaming workspace overflow")
	}
	peakWorkspace := liveWorkspace + dictMergeWorkspace
	outputBound := int64(p.totalBytes) + int64(p.maxGlobalDictBytes)
	if outputBound > math.MaxInt64-peakWorkspace || outputBound+peakWorkspace > math.MaxInt64-fixedBuildBytes || outputBound+peakWorkspace+fixedBuildBytes > math.MaxInt64-metadata {
		return 0, errors.New("typedcolumn: query-ready streaming peak size overflow")
	}
	return outputBound + peakWorkspace + fixedBuildBytes + metadata, nil
}

// EstimatedStreamingFilePeakBytes bounds the peak Go heap required by
// EmitToReadWriterAt when streaming part images, execution sidecars, and QRGD
// directly to a segment file without allocating a monolithic output buffer.
func (p *QueryReadyBaseStreamingPlan) EstimatedStreamingFilePeakBytes() (int64, error) {
	if p == nil || p.totalBytes < 0 {
		return 0, errors.New("typedcolumn: invalid query-ready streaming plan")
	}
	const fixedBuildBytes = int64(64 << 10)
	metadata := int64(len(p.parts)) * (1024 + 64)
	if len(p.parts) != 0 && metadata/int64(len(p.parts)) != 1088 {
		return 0, errors.New("typedcolumn: query-ready streaming metadata size overflow")
	}
	headerAndTable := int64(queryReadyBaseHeaderBytes) + int64(len(p.parts))*int64(queryReadyBasePartEntryBytes)
	emitWorkers := int64(p.emitWorkers)
	if emitWorkers < 1 {
		emitWorkers = 1
	}
	if p.maxLiveBytes > 0 && p.maxLiveBytes > math.MaxInt64/emitWorkers {
		return 0, errors.New("typedcolumn: query-ready streaming live workspace overflow")
	}
	liveWorkspace := p.maxLiveBytes * emitWorkers
	// Phase 2 (column-at-a-time QRGD loser-tree merge + streaming WriteAt) runs
	// strictly after Phase 1 emitter buffers are released.
	var dictMergeWorkspace int64
	if p.maxGlobalDictBytes > 0 {
		if int64(p.maxGlobalDictBytes) > math.MaxInt64/QueryReadyGlobalDictMergeWorkspaceMultiplier {
			return 0, errors.New("typedcolumn: query-ready streaming global dictionary workspace overflow")
		}
		dictMergeWorkspace = int64(p.maxGlobalDictBytes) * QueryReadyGlobalDictMergeWorkspaceMultiplier
	}
	phasePeak := liveWorkspace
	if dictMergeWorkspace > phasePeak {
		phasePeak = dictMergeWorkspace
	}
	if phasePeak > math.MaxInt64-headerAndTable || phasePeak+headerAndTable > math.MaxInt64-fixedBuildBytes || phasePeak+headerAndTable+fixedBuildBytes > math.MaxInt64-metadata {
		return 0, errors.New("typedcolumn: query-ready streaming file peak size overflow")
	}
	return phasePeak + headerAndTable + fixedBuildBytes + metadata, nil
}

// Emit rereads every source through load, validates it against pass-one
// metadata, and writes the deterministic QRBG payload without retaining prior
// sources. A mismatch fails closed before that source is emitted.
func (p *QueryReadyBaseStreamingPlan) Emit(load func(int) (QueryReadyBasePartInput, error)) (QueryReadyBaseBuildResult, error) {
	if p == nil || load == nil {
		return QueryReadyBaseBuildResult{}, errors.New("typedcolumn: invalid query-ready streaming emit")
	}
	started := time.Now()
	out := make([]byte, p.totalBytes, p.totalBytes+p.maxGlobalDictBytes)
	binary.LittleEndian.PutUint32(out[0:4], queryReadyBaseMagic)
	binary.LittleEndian.PutUint16(out[4:6], queryReadyBaseVersion)
	binary.LittleEndian.PutUint64(out[8:16], p.identity.Generation)
	copy(out[16:48], p.identity.SchemaHash[:])
	binary.LittleEndian.PutUint32(out[48:52], uint32(len(p.parts)))
	binary.LittleEndian.PutUint64(out[64:72], uint64(p.payloadOffset))
	binary.LittleEndian.PutUint64(out[72:80], uint64(p.totalBytes))
	dependencies := make([]QueryReadyBaseDependency, len(p.parts))
	emitOne := func(i int) error {
		expected := p.parts[i]
		input, err := load(expected.ordinal)
		if err != nil {
			return err
		}
		parsed, execution, columns, err := inspectQueryReadyBasePart(p.identity, input)
		if err != nil {
			return err
		}
		if input.SourceGeneration != expected.sourceGeneration || input.PrimaryIDMode != expected.primaryIDMode || input.PrimaryIDBase != expected.primaryIDBase || parsed.PartID != expected.partID || parsed.Rows != expected.rows || len(input.Image.Bytes) != expected.imageBytes || queryReadyBasePartChecksum(input.Image.Bytes) != expected.imageChecksum || len(execution) != expected.executionBytes || queryReadyBasePartChecksum(execution) != expected.executionChecksum || columns != expected.executionColumns {
			return fmt.Errorf("typedcolumn: query-ready streaming source[%d] changed between plan and emit", i)
		}
		entryOff := queryReadyBaseHeaderBytes + i*queryReadyBasePartEntryBytes
		entry := out[entryOff : entryOff+queryReadyBasePartEntryBytes]
		binary.LittleEndian.PutUint64(entry[0:8], expected.sourceGeneration)
		binary.LittleEndian.PutUint64(entry[8:16], expected.partID)
		binary.LittleEndian.PutUint64(entry[16:24], uint64(expected.imageOffset))
		binary.LittleEndian.PutUint64(entry[24:32], uint64(expected.imageBytes))
		binary.LittleEndian.PutUint64(entry[32:40], uint64(expected.rows))
		binary.LittleEndian.PutUint64(entry[40:48], uint64(parsed.ManifestBytes))
		copy(entry[48:80], expected.imageChecksum[:])
		binary.LittleEndian.PutUint64(entry[80:88], uint64(expected.primaryIDBase))
		entry[88] = byte(expected.primaryIDMode)
		binary.LittleEndian.PutUint64(entry[96:104], uint64(expected.executionOffset))
		binary.LittleEndian.PutUint64(entry[104:112], uint64(expected.executionBytes))
		copy(entry[112:144], expected.executionChecksum[:])
		copy(out[expected.imageOffset:expected.imageOffset+expected.imageBytes], input.Image.Bytes)
		copy(out[expected.executionOffset:expected.executionOffset+expected.executionBytes], execution)
		dependencies[i] = QueryReadyBaseDependency{SourceGeneration: expected.sourceGeneration, PartID: expected.partID, Rows: expected.rows, ImageBytes: expected.imageBytes, ImageChecksum: expected.imageChecksum, PrimaryIDMode: expected.primaryIDMode, PrimaryIDBase: expected.primaryIDBase}
		return nil
	}
	workers := p.emitWorkers
	if workers <= 0 {
		workers = 1
	}
	workers = min(workers, runtime.GOMAXPROCS(0), len(p.parts), 8)
	if len(p.parts) < 4 || workers <= 1 {
		for i := range p.parts {
			if err := emitOne(i); err != nil {
				return QueryReadyBaseBuildResult{}, err
			}
		}
	} else {
		var nextPart atomic.Int64
		var failed atomic.Bool
		workerErrs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(worker int) {
				defer wg.Done()
				for {
					if failed.Load() {
						return
					}
					i := int(nextPart.Add(1) - 1)
					if i >= len(p.parts) {
						return
					}
					if err := emitOne(i); err != nil {
						workerErrs[worker] = err
						failed.Store(true)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		for _, err := range workerErrs {
			if err != nil {
				return QueryReadyBaseBuildResult{}, err
			}
		}
	}
	var rows, inputBytes, executionBytes int64
	var executionColumns int
	for _, expected := range p.parts {
		rows += int64(expected.rows)
		inputBytes += int64(expected.imageBytes)
		executionBytes += int64(expected.executionBytes)
		executionColumns += expected.executionColumns
	}
	partImages := make([]ColumnPartImage, len(p.parts))
	for i := range p.parts {
		expected := p.parts[i]
		partBytes := out[expected.imageOffset : expected.imageOffset+expected.imageBytes]
		manifestLen, err := ColumnPartImageManifestLength(partBytes[:ColumnPartImageManifestHeaderBytes])
		if err != nil {
			return QueryReadyBaseBuildResult{}, err
		}
		img, err := ParseColumnPartImageManifest(partBytes[:manifestLen], len(partBytes))
		if err != nil {
			return QueryReadyBaseBuildResult{}, err
		}
		img.Bytes = partBytes
		partImages[i] = img
	}
	if globalDictBytes, err := buildQueryReadyGlobalDictSection(partImages); err != nil {
		return QueryReadyBaseBuildResult{}, err
	} else if len(globalDictBytes) > 0 {
		gdOffset, err := queryReadyBaseAlign(len(out), queryReadyBasePayloadAlignment)
		if err != nil {
			return QueryReadyBaseBuildResult{}, err
		}
		newTotal := gdOffset + len(globalDictBytes)
		if newTotal <= cap(out) {
			oldLen := len(out)
			out = out[:newTotal]
			clear(out[oldLen:gdOffset])
			copy(out[gdOffset:], globalDictBytes)
		} else {
			grown := make([]byte, newTotal)
			copy(grown, out)
			copy(grown[gdOffset:], globalDictBytes)
			out = grown
		}
		gdCRC := crc.ChecksumCastagnoli(globalDictBytes)
		binary.LittleEndian.PutUint64(out[72:80], uint64(len(out)))
		binary.LittleEndian.PutUint64(out[80:88], uint64(gdOffset))
		binary.LittleEndian.PutUint64(out[88:96], uint64(len(globalDictBytes)))
		binary.LittleEndian.PutUint32(out[96:100], gdCRC)
		clear(out[100:128])
	}
	table := out[queryReadyBaseHeaderBytes : queryReadyBaseHeaderBytes+len(p.parts)*queryReadyBasePartEntryBytes]
	binary.LittleEndian.PutUint32(out[56:60], crc.ChecksumCastagnoli(table))
	binary.LittleEndian.PutUint32(out[52:56], queryReadyBaseHeaderChecksum(out[:queryReadyBaseHeaderBytes]))
	return QueryReadyBaseBuildResult{Bytes: out, Dependencies: dependencies, Stats: QueryReadyBaseBuildStats{Parts: len(p.parts), Rows: rows, InputBytes: inputBytes, OutputBytes: int64(len(out)), PeakEncodedBufferBytes: int64(len(out)), BytesCopied: inputBytes + executionBytes, BytesHashed: inputBytes + executionBytes, BytesChecksummed: int64(len(table) + queryReadyBaseHeaderBytes), ExecutionBytes: executionBytes, ExecutionColumns: executionColumns, ValidationTime: p.validationTime, BuildTime: time.Since(started) + p.validationTime}}, nil
}

// EmitToReadWriterAt streams the deterministic QRBG v4 container directly to rw
// using concurrent WriteAt calls without allocating a monolithic output buffer.
// Returned QueryReadyBaseBuildResult.Bytes is nil; OutputBytes reports the exact
// container length written to rw, and PeakEncodedBufferBytes bounds the in-memory
// buffers held during emission.
func (p *QueryReadyBaseStreamingPlan) EmitToReadWriterAt(rw interface {
	io.ReaderAt
	io.WriterAt
}, load func(int) (QueryReadyBasePartInput, error)) (QueryReadyBaseBuildResult, error) {
	if p == nil || rw == nil || load == nil {
		return QueryReadyBaseBuildResult{}, errors.New("typedcolumn: invalid query-ready streaming file emit")
	}
	started := time.Now()
	headerAndTableLen := queryReadyBaseHeaderBytes + len(p.parts)*queryReadyBasePartEntryBytes
	headerAndTable := make([]byte, headerAndTableLen)
	binary.LittleEndian.PutUint32(headerAndTable[0:4], queryReadyBaseMagic)
	binary.LittleEndian.PutUint16(headerAndTable[4:6], queryReadyBaseVersion)
	binary.LittleEndian.PutUint64(headerAndTable[8:16], p.identity.Generation)
	copy(headerAndTable[16:48], p.identity.SchemaHash[:])
	binary.LittleEndian.PutUint32(headerAndTable[48:52], uint32(len(p.parts)))
	binary.LittleEndian.PutUint64(headerAndTable[64:72], uint64(p.payloadOffset))
	binary.LittleEndian.PutUint64(headerAndTable[72:80], uint64(p.totalBytes))

	if pad := p.payloadOffset - headerAndTableLen; pad > 0 {
		if err := writeZerosAt(rw, int64(headerAndTableLen), pad); err != nil {
			return QueryReadyBaseBuildResult{}, err
		}
	}

	dependencies := make([]QueryReadyBaseDependency, len(p.parts))
	partDictMetas := make([]streamPartDictMeta, len(p.parts))
	emitOne := func(i int) error {
		expected := p.parts[i]
		input, err := load(expected.ordinal)
		if err != nil {
			return err
		}
		parsed, execution, columns, err := inspectQueryReadyBasePart(p.identity, input)
		if err != nil {
			return err
		}
		if input.SourceGeneration != expected.sourceGeneration || input.PrimaryIDMode != expected.primaryIDMode || input.PrimaryIDBase != expected.primaryIDBase || parsed.PartID != expected.partID || parsed.Rows != expected.rows || len(input.Image.Bytes) != expected.imageBytes || queryReadyBasePartChecksum(input.Image.Bytes) != expected.imageChecksum || len(execution) != expected.executionBytes || queryReadyBasePartChecksum(execution) != expected.executionChecksum || columns != expected.executionColumns {
			return fmt.Errorf("typedcolumn: query-ready streaming source[%d] changed between plan and emit", i)
		}
		// Zero alignment gaps preceding image and execution sidecar.
		prevEnd := p.payloadOffset
		if i > 0 {
			prevEnd = p.parts[i-1].executionOffset + p.parts[i-1].executionBytes
		}
		if gap := expected.imageOffset - prevEnd; gap > 0 {
			if err := writeZerosAt(rw, int64(prevEnd), gap); err != nil {
				return err
			}
		}
		if err := writeAllAt(rw, input.Image.Bytes, int64(expected.imageOffset)); err != nil {
			return err
		}
		imgEnd := expected.imageOffset + expected.imageBytes
		if gap := expected.executionOffset - imgEnd; gap > 0 {
			if err := writeZerosAt(rw, int64(imgEnd), gap); err != nil {
				return err
			}
		}
		if err := writeAllAt(rw, execution, int64(expected.executionOffset)); err != nil {
			return err
		}

		// Record lightweight dictionary metadata for Phase 2 without retaining image bytes.
		meta := streamPartDictMeta{imageOffset: expected.imageOffset}
		if descSec, derr := parsed.singleSection(ColumnPartImageSectionDescriptor); derr == nil {
			_, descCols, cerr := decodeColumnPartDescriptorSection(input.Image.Bytes[descSec.Offset : descSec.Offset+descSec.Length])
			if cerr != nil {
				return cerr
			}
			for _, c := range descCols {
				if c.Definition.Type == ColumnTypeLowCardinalityCode {
					meta.stringCols = append(meta.stringCols, c.Definition.Name)
					if c.Definition.Encoding == EncodingNullableInt64 {
						meta.nullableCol = append(meta.nullableCol, c.Definition.Name)
					}
				}
			}
		} else {
			return derr
		}
		dictSecs := parsed.sectionsByKind(ColumnPartImageSectionDictionaries)
		if len(dictSecs) > 1 {
			return fmt.Errorf("typedcolumn: image has %d dictionary sections, want 1", len(dictSecs))
		}
		if len(dictSecs) == 1 {
			meta.hasDictSec = true
			meta.dictSec = dictSecs[0]
		}
		partDictMetas[i] = meta

		entryOff := queryReadyBaseHeaderBytes + i*queryReadyBasePartEntryBytes
		entry := headerAndTable[entryOff : entryOff+queryReadyBasePartEntryBytes]
		binary.LittleEndian.PutUint64(entry[0:8], expected.sourceGeneration)
		binary.LittleEndian.PutUint64(entry[8:16], expected.partID)
		binary.LittleEndian.PutUint64(entry[16:24], uint64(expected.imageOffset))
		binary.LittleEndian.PutUint64(entry[24:32], uint64(expected.imageBytes))
		binary.LittleEndian.PutUint64(entry[32:40], uint64(expected.rows))
		binary.LittleEndian.PutUint64(entry[40:48], uint64(parsed.ManifestBytes))
		copy(entry[48:80], expected.imageChecksum[:])
		binary.LittleEndian.PutUint64(entry[80:88], uint64(expected.primaryIDBase))
		entry[88] = byte(expected.primaryIDMode)
		binary.LittleEndian.PutUint64(entry[96:104], uint64(expected.executionOffset))
		binary.LittleEndian.PutUint64(entry[104:112], uint64(expected.executionBytes))
		copy(entry[112:144], expected.executionChecksum[:])
		dependencies[i] = QueryReadyBaseDependency{SourceGeneration: expected.sourceGeneration, PartID: expected.partID, Rows: expected.rows, ImageBytes: expected.imageBytes, ImageChecksum: expected.imageChecksum, PrimaryIDMode: expected.primaryIDMode, PrimaryIDBase: expected.primaryIDBase}
		return nil
	}

	workers := p.emitWorkers
	if workers <= 0 {
		workers = 1
	}
	workers = min(workers, runtime.GOMAXPROCS(0), len(p.parts), 8)
	if len(p.parts) < 4 || workers <= 1 {
		for i := range p.parts {
			if err := emitOne(i); err != nil {
				return QueryReadyBaseBuildResult{}, err
			}
		}
	} else {
		var nextPart atomic.Int64
		var failed atomic.Bool
		workerErrs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(worker int) {
				defer wg.Done()
				for {
					if failed.Load() {
						return
					}
					i := int(nextPart.Add(1) - 1)
					if i >= len(p.parts) {
						return
					}
					if err := emitOne(i); err != nil {
						workerErrs[worker] = err
						failed.Store(true)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		for _, err := range workerErrs {
			if err != nil {
				return QueryReadyBaseBuildResult{}, err
			}
		}
	}

	var rows, inputBytes, executionBytes int64
	var executionColumns int
	for _, expected := range p.parts {
		rows += int64(expected.rows)
		inputBytes += int64(expected.imageBytes)
		executionBytes += int64(expected.executionBytes)
		executionColumns += expected.executionColumns
	}

	finalTotalBytes := p.totalBytes
	var dictPeakBytes int64
	var gdChecksummed int64
	if len(p.parts) > 0 {
		gdOffset, err := queryReadyBaseAlign(p.totalBytes, queryReadyBasePayloadAlignment)
		if err != nil {
			return QueryReadyBaseBuildResult{}, err
		}
		gdWorkers := p.emitWorkers
		if gdWorkers < 1 {
			gdWorkers = 1
		}
		gdLen, gdCRC, peakBuf, err := streamQueryReadyGlobalDictSection(rw, int64(gdOffset), partDictMetas, gdWorkers)
		if err != nil {
			return QueryReadyBaseBuildResult{}, err
		}
		dictPeakBytes = peakBuf
		if gdLen > 0 {
			if pad := gdOffset - p.totalBytes; pad > 0 {
				if err := writeZerosAt(rw, int64(p.totalBytes), pad); err != nil {
					return QueryReadyBaseBuildResult{}, err
				}
			}
			finalTotalBytes = gdOffset + gdLen
			gdChecksummed = int64(gdLen)
			binary.LittleEndian.PutUint64(headerAndTable[72:80], uint64(finalTotalBytes))
			binary.LittleEndian.PutUint64(headerAndTable[80:88], uint64(gdOffset))
			binary.LittleEndian.PutUint64(headerAndTable[88:96], uint64(gdLen))
			binary.LittleEndian.PutUint32(headerAndTable[96:100], gdCRC)
			clear(headerAndTable[100:128])
		}
	}

	table := headerAndTable[queryReadyBaseHeaderBytes:headerAndTableLen]
	binary.LittleEndian.PutUint32(headerAndTable[56:60], crc.ChecksumCastagnoli(table))
	binary.LittleEndian.PutUint32(headerAndTable[52:56], queryReadyBaseHeaderChecksum(headerAndTable[:queryReadyBaseHeaderBytes]))
	if err := writeAllAt(rw, headerAndTable, 0); err != nil {
		return QueryReadyBaseBuildResult{}, err
	}

	emitWorkerCount := int64(max(1, workers))
	phasePeak := p.maxLiveBytes * emitWorkerCount
	if dictPeakBytes > phasePeak {
		phasePeak = dictPeakBytes
	}
	peakBufBytes := int64(headerAndTableLen) + phasePeak

	return QueryReadyBaseBuildResult{
		Dependencies: dependencies,
		Stats: QueryReadyBaseBuildStats{
			Parts:                  len(p.parts),
			Rows:                   rows,
			InputBytes:             inputBytes,
			OutputBytes:            int64(finalTotalBytes),
			PeakEncodedBufferBytes: peakBufBytes,
			BytesCopied:            inputBytes + executionBytes,
			BytesHashed:            inputBytes + executionBytes,
			BytesChecksummed:       int64(headerAndTableLen) + gdChecksummed,
			ExecutionBytes:         executionBytes,
			ExecutionColumns:       executionColumns,
			ValidationTime:         p.validationTime,
			BuildTime:              time.Since(started) + p.validationTime,
		},
	}, nil
}

func validatePrimaryKeyColumnMatchesRowLocators(desc ColumnPartDescriptor, columns map[string]ColumnPartColumn, expectedIDAt func(partRow int) int64) error {
	if len(desc.LogicalPrimaryKey) != 1 {
		return fmt.Errorf("typedcolumn: row locator validation requires one logical primary key column, got %d", len(desc.LogicalPrimaryKey))
	}
	primaryColumnName := desc.LogicalPrimaryKey[0]
	column, ok := columns[primaryColumnName]
	if !ok {
		return fmt.Errorf("typedcolumn: row locator validation missing primary key column %s", primaryColumnName)
	}
	if column.Definition.Type != ColumnTypeInt64 {
		return fmt.Errorf("typedcolumn: row locator validation primary key column %s type=%s want int64", primaryColumnName, column.Definition.Type)
	}
	var reader GranuleReader
	var scratch []int64
	coveredRows := 0
	for blockIndex, block := range column.Blocks {
		values, err := reader.DecodeInt64Into(scratch[:0], block.Granule)
		if err != nil {
			return fmt.Errorf("typedcolumn: decode primary key column %s block %d: %w", primaryColumnName, blockIndex, err)
		}
		scratch = values
		if len(values) != block.Descriptor.RowCount {
			return fmt.Errorf("typedcolumn: primary key column %s block %d decoded rows=%d want %d", primaryColumnName, blockIndex, len(values), block.Descriptor.RowCount)
		}
		for rowOffset, primaryID := range values {
			partRow := block.Descriptor.FirstRow + rowOffset
			if partRow < 0 || partRow >= desc.RowCount {
				return fmt.Errorf("typedcolumn: primary key column %s part row=%d outside rows=%d", primaryColumnName, partRow, desc.RowCount)
			}
			wantID := expectedIDAt(partRow)
			if primaryID != wantID {
				return fmt.Errorf("typedcolumn: row locator primary id %d points to part row %d want %d", wantID, partRow, primaryID)
			}
		}
		coveredRows += len(values)
	}
	if coveredRows != desc.RowCount {
		return fmt.Errorf("typedcolumn: primary key column %s covered %d rows want %d", primaryColumnName, coveredRows, desc.RowCount)
	}
	return nil
}

func validateRowLocatorForDensePartLocal(image ColumnPartImage, decoded *ColumnPart) (bool, error) {
	if decoded == nil {
		return false, nil
	}
	desc := decoded.Descriptor
	sections := image.sectionsByKind(ColumnPartImageSectionRowLocators)
	if len(sections) != 1 {
		return false, nil
	}
	section := sections[0]
	switch section.Encoding {
	case EncodingRowLocatorContiguous:
		data, err := image.rowLocatorSectionBytes(section)
		if err != nil {
			return true, err
		}
		if len(data) != rowLocatorContiguousPayloadBytes {
			return true, fmt.Errorf("typedcolumn: contiguous row locator section bytes=%d want %d", len(data), rowLocatorContiguousPayloadBytes)
		}
		dec := columnPartImageDecoder{data: data}
		magic, err := dec.u32()
		if err != nil {
			return true, err
		}
		if magic != rowLocatorContiguousMagic {
			return true, fmt.Errorf("typedcolumn: invalid contiguous row locator magic 0x%x", magic)
		}
		version, err := dec.u16()
		if err != nil {
			return true, err
		}
		if version != rowLocatorContiguousVersion {
			return true, fmt.Errorf("typedcolumn: unsupported contiguous row locator version %d", version)
		}
		reserved, err := dec.u16()
		if err != nil {
			return true, err
		}
		if reserved != 0 {
			return true, fmt.Errorf("typedcolumn: contiguous row locator reserved=%d want 0", reserved)
		}
		partID, err := dec.u64()
		if err != nil {
			return true, err
		}
		if partID != desc.PartID {
			return true, fmt.Errorf("typedcolumn: contiguous row locator part id=%d want %d", partID, desc.PartID)
		}
		rows, err := dec.u64()
		if err != nil {
			return true, err
		}
		if uint64(int(rows)) != rows {
			return true, fmt.Errorf("typedcolumn: contiguous row locator rows=%d exceed host int", rows)
		}
		rowCount := int(rows)
		if rowCount != desc.RowCount || rowCount != section.Rows {
			return true, fmt.Errorf("typedcolumn: contiguous row locator rows=%d want descriptor=%d section=%d", rowCount, desc.RowCount, section.Rows)
		}
		base, err := dec.i64()
		if err != nil {
			return true, err
		}
		if rowCount > 0 && base > math.MaxInt64-int64(rowCount-1) {
			return true, fmt.Errorf("typedcolumn: contiguous row locator base=%d rows=%d exceeds int64 primary id range", base, rowCount)
		}
		if !granulesCoverContiguously(desc) {
			return false, nil
		}
		if rowCount > 0 && base != 0 {
			return true, fmt.Errorf("dense part-local ID %d outside [0,%d)", base, rowCount)
		}
		if err := validatePrimaryKeyColumnMatchesRowLocators(desc, decoded.Columns, func(partRow int) int64 {
			return base + int64(partRow)
		}); err != nil {
			return true, err
		}
		return true, nil
	case EncodingRowLocatorRuns:
		data, err := image.rowLocatorSectionBytes(section)
		if err != nil {
			return true, err
		}
		runs, err := parseAndValidateRowLocatorRuns(data, desc, section)
		if err != nil {
			return true, err
		}
		if !granulesCoverContiguously(desc) {
			return false, nil
		}
		for _, run := range runs {
			if run.basePrimaryID < 0 {
				return true, fmt.Errorf("dense part-local ID %d outside [0,%d)", run.basePrimaryID, desc.RowCount)
			}
			hi := run.basePrimaryID + int64(run.rowCount-1)
			if hi >= int64(desc.RowCount) {
				return true, fmt.Errorf("dense part-local ID %d outside [0,%d)", hi, desc.RowCount)
			}
		}
		runIdx := 0
		if err := validatePrimaryKeyColumnMatchesRowLocators(desc, decoded.Columns, func(partRow int) int64 {
			partRowU64 := uint64(partRow)
			if runIdx < len(runs) && (partRowU64 < runs[runIdx].partRowStart || partRowU64 >= runs[runIdx].partRowStart+runs[runIdx].rowCount) {
				if runIdx+1 < len(runs) && partRowU64 >= runs[runIdx+1].partRowStart && partRowU64 < runs[runIdx+1].partRowStart+runs[runIdx+1].rowCount {
					runIdx++
				} else {
					runIdx = sort.Search(len(runs), func(i int) bool {
						return runs[i].partRowStart+runs[i].rowCount > partRowU64
					})
				}
			}
			return runs[runIdx].basePrimaryID + int64(partRowU64-runs[runIdx].partRowStart)
		}); err != nil {
			return true, err
		}
		return true, nil
	case EncodingRowLocatorCompact:
		data, err := image.rowLocatorSectionBytes(section)
		if err != nil {
			return true, err
		}
		rowCount, err := parseCompactRowLocatorHeader(data, desc, section)
		if err != nil {
			return true, err
		}
		if !granulesCoverContiguously(desc) {
			return false, nil
		}
		seen := make([]uint64, (rowCount+63)/64)
		for r := 0; r < rowCount; r++ {
			primaryID := int64(binary.LittleEndian.Uint64(data[rowLocatorCompactHeaderBytes+r*rowLocatorCompactEntryBytes:]))
			if primaryID < 0 || primaryID >= int64(rowCount) {
				return true, fmt.Errorf("dense part-local ID %d outside [0,%d)", primaryID, rowCount)
			}
			word := uint64(primaryID) >> 6
			bit := uint64(1) << (uint64(primaryID) & 63)
			if seen[word]&bit != 0 {
				return true, fmt.Errorf("typedcolumn: duplicate compact row locator primary id %d", primaryID)
			}
			seen[word] |= bit
		}
		if err := validatePrimaryKeyColumnMatchesRowLocators(desc, decoded.Columns, func(partRow int) int64 {
			return int64(binary.LittleEndian.Uint64(data[rowLocatorCompactHeaderBytes+partRow*rowLocatorCompactEntryBytes:]))
		}); err != nil {
			return true, err
		}
		return true, nil
	default:
		return false, nil
	}
}

func inspectQueryReadyBasePart(identity QueryReadyBaseIdentity, input QueryReadyBasePartInput) (ColumnPartImage, []byte, int, error) {
	if input.SourceGeneration == 0 || input.SourceGeneration > identity.Generation {
		return ColumnPartImage{}, nil, 0, fmt.Errorf("typedcolumn: query-ready base source generation=%d exceeds base generation=%d", input.SourceGeneration, identity.Generation)
	}
	parsed, err := ParseColumnPartImage(input.Image.Bytes)
	if err != nil {
		return ColumnPartImage{}, nil, 0, err
	}
	decoded, err := ColumnPartFromImageWithOptions(parsed, ColumnPartImageReadOptions{})
	if err != nil {
		return ColumnPartImage{}, nil, 0, err
	}
	if input.PrimaryIDMode == QueryReadyPrimaryIDDensePartLocal {
		if err := validateQueryReadyPrimaryIDMetadata(input.PrimaryIDMode, input.PrimaryIDBase, int64(decoded.Descriptor.RowCount)); err != nil {
			return ColumnPartImage{}, nil, 0, err
		}
		handled, fastErr := validateRowLocatorForDensePartLocal(parsed, decoded)
		if fastErr != nil {
			return ColumnPartImage{}, nil, 0, fastErr
		}
		if !handled {
			decodedWithLoc, err := ColumnPartFromImageWithOptions(parsed, ColumnPartImageReadOptions{IncludeRowLocators: true, ValidateRowLocators: true})
			if err != nil {
				return ColumnPartImage{}, nil, 0, err
			}
			if err := validateQueryReadyPrimaryIDInput(input, decodedWithLoc); err != nil {
				return ColumnPartImage{}, nil, 0, err
			}
		}
	} else if err := validateQueryReadyPrimaryIDInput(input, decoded); err != nil {
		return ColumnPartImage{}, nil, 0, err
	}
	if _, err := CertifyColumnPartLayoutContractFromImage(parsed); err != nil {
		return ColumnPartImage{}, nil, 0, err
	}
	execution, columns, err := buildQueryReadyExecutionImage(decoded)
	if err != nil {
		return ColumnPartImage{}, nil, 0, err
	}
	return parsed, execution, columns, nil
}

// prepareQueryReadyBaseGeneration validates the complete logical input set and
// computes the exact deterministic layout without allocating the output image.
// Envelope builders use the plan to encode QRBG directly into their final
// buffer, avoiding a second whole-generation allocation and copy.
func prepareQueryReadyBaseGeneration(identity QueryReadyBaseIdentity, inputs []QueryReadyBasePartInput) (queryReadyBaseBuildPlan, error) {
	if err := validateQueryReadyBaseIdentity(identity); err != nil {
		return queryReadyBaseBuildPlan{}, err
	}
	parts := make([]queryReadyBaseBuildPart, len(inputs))
	var validationTime time.Duration
	for i, input := range inputs {
		if input.SourceGeneration == 0 {
			return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base part[%d] source generation is zero", i)
		}
		if input.SourceGeneration > identity.Generation {
			return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base part[%d] source generation=%d exceeds base generation=%d", i, input.SourceGeneration, identity.Generation)
		}
		validationStarted := time.Now()
		parsed, err := ParseColumnPartImage(input.Image.Bytes)
		if err != nil {
			return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base part[%d] validate image: %w", i, err)
		}
		decoded, err := ColumnPartFromImageWithOptions(parsed, ColumnPartImageReadOptions{})
		if err != nil {
			return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base part[%d] validate structures: %w", i, err)
		}
		if input.PrimaryIDMode == QueryReadyPrimaryIDDensePartLocal {
			if err := validateQueryReadyPrimaryIDMetadata(input.PrimaryIDMode, input.PrimaryIDBase, int64(decoded.Descriptor.RowCount)); err != nil {
				return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base part[%d] primary IDs: %w", i, err)
			}
			handled, fastErr := validateRowLocatorForDensePartLocal(parsed, decoded)
			if fastErr != nil {
				return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base part[%d] primary IDs: %w", i, fastErr)
			}
			if !handled {
				decodedWithLoc, err := ColumnPartFromImageWithOptions(parsed, ColumnPartImageReadOptions{IncludeRowLocators: true, ValidateRowLocators: true})
				if err != nil {
					return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base part[%d] validate structures: %w", i, err)
				}
				if err := validateQueryReadyPrimaryIDInput(input, decodedWithLoc); err != nil {
					return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base part[%d] primary IDs: %w", i, err)
				}
			}
		} else if err := validateQueryReadyPrimaryIDInput(input, decoded); err != nil {
			return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base part[%d] primary IDs: %w", i, err)
		}
		if _, err := CertifyColumnPartLayoutContractFromImage(parsed); err != nil {
			return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base part[%d] certify layout: %w", i, err)
		}
		execution, executionColumns, err := buildQueryReadyExecutionImage(decoded)
		if err != nil {
			return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base part[%d] build execution image: %w", i, err)
		}
		validationTime += time.Since(validationStarted)
		parts[i] = queryReadyBaseBuildPart{
			input:             input,
			parsed:            parsed,
			checksum:          queryReadyBasePartChecksum(input.Image.Bytes),
			execution:         execution,
			executionChecksum: queryReadyBasePartChecksum(execution),
			executionColumns:  executionColumns,
		}
		parts[i].dependency = QueryReadyBaseDependency{
			SourceGeneration: input.SourceGeneration,
			PartID:           parsed.PartID,
			Rows:             parsed.Rows,
			ImageBytes:       len(input.Image.Bytes),
			ImageChecksum:    parts[i].checksum,
			PrimaryIDMode:    input.PrimaryIDMode,
			PrimaryIDBase:    input.PrimaryIDBase,
		}
	}
	sort.Slice(parts, func(i, j int) bool {
		if parts[i].input.SourceGeneration != parts[j].input.SourceGeneration {
			return parts[i].input.SourceGeneration < parts[j].input.SourceGeneration
		}
		return parts[i].parsed.PartID < parts[j].parsed.PartID
	})
	for i := 1; i < len(parts); i++ {
		if parts[i-1].input.SourceGeneration == parts[i].input.SourceGeneration && parts[i-1].parsed.PartID == parts[i].parsed.PartID {
			return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base duplicate dependency generation=%d part_id=%d", parts[i].input.SourceGeneration, parts[i].parsed.PartID)
		}
	}
	if len(parts) > math.MaxUint32 || len(parts) > (math.MaxInt-queryReadyBaseHeaderBytes)/queryReadyBasePartEntryBytes {
		return queryReadyBaseBuildPlan{}, fmt.Errorf("typedcolumn: query-ready base parts=%d exceed format bounds", len(parts))
	}
	tableBytes := len(parts) * queryReadyBasePartEntryBytes
	payloadOffset, err := queryReadyBaseAlign(queryReadyBaseHeaderBytes+tableBytes, queryReadyBasePayloadAlignment)
	if err != nil {
		return queryReadyBaseBuildPlan{}, err
	}
	totalBytes := payloadOffset
	for i := range parts {
		totalBytes, err = queryReadyBaseAlign(totalBytes, columnPartImageSectionAlignment)
		if err != nil {
			return queryReadyBaseBuildPlan{}, err
		}
		parts[i].offset = totalBytes
		if len(parts[i].input.Image.Bytes) > math.MaxInt-totalBytes {
			return queryReadyBaseBuildPlan{}, errors.New("typedcolumn: query-ready base image exceeds host size")
		}
		totalBytes += len(parts[i].input.Image.Bytes)
		totalBytes, err = queryReadyBaseAlign(totalBytes, queryReadyExecutionImagePayloadAlign)
		if err != nil {
			return queryReadyBaseBuildPlan{}, err
		}
		parts[i].executionOffset = totalBytes
		if len(parts[i].execution) > math.MaxInt-totalBytes {
			return queryReadyBaseBuildPlan{}, errors.New("typedcolumn: query-ready execution image exceeds host size")
		}
		totalBytes += len(parts[i].execution)
	}
	return queryReadyBaseBuildPlan{parts: parts, payloadOffset: payloadOffset, totalBytes: totalBytes, validationTime: validationTime}, nil
}

func validateQueryReadyPrimaryIDInput(input QueryReadyBasePartInput, part *ColumnPart) error {
	if part == nil {
		return errors.New("nil typed-column part")
	}
	if err := validateQueryReadyPrimaryIDMetadata(input.PrimaryIDMode, input.PrimaryIDBase, int64(part.Descriptor.RowCount)); err != nil {
		return err
	}
	if input.PrimaryIDMode != QueryReadyPrimaryIDDensePartLocal {
		return nil
	}
	if len(part.Locators) != part.Descriptor.RowCount {
		return fmt.Errorf("dense part-local locator count=%d want rows=%d", len(part.Locators), part.Descriptor.RowCount)
	}
	for primaryID := range part.Locators {
		if primaryID < 0 || primaryID >= int64(part.Descriptor.RowCount) {
			return fmt.Errorf("dense part-local ID %d outside [0,%d)", primaryID, part.Descriptor.RowCount)
		}
	}
	return nil
}

func validateQueryReadyPrimaryIDMetadata(mode QueryReadyPrimaryIDMode, base, rows int64) error {
	if rows < 0 {
		return fmt.Errorf("negative row count %d", rows)
	}
	switch mode {
	case QueryReadyPrimaryIDPreserve:
		if base != 0 {
			return fmt.Errorf("preserved primary IDs have nonzero base %d", base)
		}
	case QueryReadyPrimaryIDDensePartLocal:
		if base < 0 {
			return fmt.Errorf("dense part-local primary ID base %d is negative", base)
		}
		if rows > 0 && base > math.MaxInt64-(rows-1) {
			return fmt.Errorf("dense part-local range base=%d rows=%d overflows int64", base, rows)
		}
	default:
		return fmt.Errorf("unsupported primary ID mode %d", mode)
	}
	return nil
}

func encodeQueryReadyBaseGeneration(identity QueryReadyBaseIdentity, plan queryReadyBaseBuildPlan, out []byte) QueryReadyBaseBuildResult {
	parts := plan.parts
	payloadOffset := plan.payloadOffset
	totalBytes := plan.totalBytes
	if len(out) != totalBytes {
		panic("typedcolumn: internal query-ready base output length mismatch")
	}
	tableBytes := len(parts) * queryReadyBasePartEntryBytes
	binary.LittleEndian.PutUint32(out[0:4], queryReadyBaseMagic)
	binary.LittleEndian.PutUint16(out[4:6], queryReadyBaseVersion)
	binary.LittleEndian.PutUint64(out[8:16], identity.Generation)
	copy(out[16:48], identity.SchemaHash[:])
	binary.LittleEndian.PutUint32(out[48:52], uint32(len(parts)))
	binary.LittleEndian.PutUint64(out[64:72], uint64(payloadOffset))
	binary.LittleEndian.PutUint64(out[72:80], uint64(totalBytes))
	dependencies := make([]QueryReadyBaseDependency, len(parts))
	var rows, inputBytes, executionBytes int64
	var executionColumns int
	for i := range parts {
		entry := out[queryReadyBaseHeaderBytes+i*queryReadyBasePartEntryBytes:]
		binary.LittleEndian.PutUint64(entry[0:8], parts[i].input.SourceGeneration)
		binary.LittleEndian.PutUint64(entry[8:16], parts[i].parsed.PartID)
		binary.LittleEndian.PutUint64(entry[16:24], uint64(parts[i].offset))
		binary.LittleEndian.PutUint64(entry[24:32], uint64(len(parts[i].input.Image.Bytes)))
		binary.LittleEndian.PutUint64(entry[32:40], uint64(parts[i].parsed.Rows))
		binary.LittleEndian.PutUint64(entry[40:48], uint64(parts[i].parsed.ManifestBytes))
		copy(entry[48:80], parts[i].checksum[:])
		binary.LittleEndian.PutUint64(entry[80:88], uint64(parts[i].input.PrimaryIDBase))
		entry[88] = byte(parts[i].input.PrimaryIDMode)
		binary.LittleEndian.PutUint64(entry[96:104], uint64(parts[i].executionOffset))
		binary.LittleEndian.PutUint64(entry[104:112], uint64(len(parts[i].execution)))
		copy(entry[112:144], parts[i].executionChecksum[:])
		copy(out[parts[i].offset:], parts[i].input.Image.Bytes)
		copy(out[parts[i].executionOffset:], parts[i].execution)
		dependencies[i] = parts[i].dependency
		rows += int64(parts[i].parsed.Rows)
		inputBytes += int64(len(parts[i].input.Image.Bytes))
		executionBytes += int64(len(parts[i].execution))
		executionColumns += parts[i].executionColumns
	}
	table := out[queryReadyBaseHeaderBytes : queryReadyBaseHeaderBytes+tableBytes]
	binary.LittleEndian.PutUint32(out[56:60], crc.ChecksumCastagnoli(table))
	binary.LittleEndian.PutUint32(out[52:56], queryReadyBaseHeaderChecksum(out[:queryReadyBaseHeaderBytes]))
	return QueryReadyBaseBuildResult{
		Bytes:        out,
		Dependencies: dependencies,
		Stats: QueryReadyBaseBuildStats{
			Parts:            len(parts),
			Rows:             rows,
			InputBytes:       inputBytes,
			OutputBytes:      int64(len(out)),
			BytesCopied:      inputBytes + executionBytes,
			BytesHashed:      inputBytes + executionBytes,
			BytesChecksummed: int64(tableBytes + queryReadyBaseHeaderBytes),
			ExecutionBytes:   executionBytes,
			ExecutionColumns: executionColumns,
			ValidationTime:   plan.validationTime,
		},
	}
}

// QueryReadyBaseOpenOptions controls optional read-time validation behavior
// when opening a query-ready base generation. The zero value enforces full
// fail-closed verification (header/table CRC32, zero-padding scans, per-part
// XXH3-128 checksums, and global dictionary CRC32C).
type QueryReadyBaseOpenOptions struct {
	// SkipPayloadChecksums skips per-part XXH3-128 payload/execution hashing,
	// multi-KB zero-padding scans, and global dictionary CRC32C while still
	// enforcing magic, version, reserved header bytes, header/table CRC32,
	// identity, alignment, bounds, and structural parsing.
	SkipPayloadChecksums bool
}

func OpenQueryReadyBaseGeneration(data []byte, expected QueryReadyBaseIdentity) (*QueryReadyBaseGeneration, error) {
	return OpenQueryReadyBaseGenerationWithOptions(data, expected, QueryReadyBaseOpenOptions{})
}

func OpenQueryReadyBaseGenerationWithOptions(data []byte, expected QueryReadyBaseIdentity, opts QueryReadyBaseOpenOptions) (*QueryReadyBaseGeneration, error) {
	return openQueryReadyBaseGeneration(data, expected, false, nil, opts)
}

func OpenQueryReadyBaseGenerationFile(path string, expected QueryReadyBaseIdentity) (*QueryReadyBaseGeneration, error) {
	return OpenQueryReadyBaseGenerationFileWithOptions(path, expected, QueryReadyBaseOpenOptions{})
}

func OpenQueryReadyBaseGenerationFileWithOptions(path string, expected QueryReadyBaseIdentity, opts QueryReadyBaseOpenOptions) (*QueryReadyBaseGeneration, error) {
	return OpenQueryReadyBaseGenerationFileRangeWithOptions(path, 0, 0, expected, opts)
}

// OpenQueryReadyBaseGenerationFileRange maps one exact QRBG image embedded in
// a segment file. Offset and length must either both be zero (whole file) or
// describe a non-empty in-bounds range. The mapping owner may include page
// alignment prefix bytes; Stats.BytesMapped reports that actual mapped span.
func OpenQueryReadyBaseGenerationFileRange(path string, offset, length int64, expected QueryReadyBaseIdentity) (*QueryReadyBaseGeneration, error) {
	return OpenQueryReadyBaseGenerationFileRangeWithOptions(path, offset, length, expected, QueryReadyBaseOpenOptions{})
}

func OpenQueryReadyBaseGenerationFileRangeWithOptions(path string, offset, length int64, expected QueryReadyBaseIdentity, opts QueryReadyBaseOpenOptions) (*QueryReadyBaseGeneration, error) {
	started := time.Now()
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	logicalLength, err := queryReadyGenerationFileRange(file, offset, length)
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("typedcolumn: query-ready base range %q: %w", path, err)
	}
	data, mapping, err := mmapQueryReadyBaseFileRange(file, offset, logicalLength)
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("typedcolumn: mmap query-ready base %q offset=%d length=%d: %w", path, offset, logicalLength, err)
	}
	release := func() error {
		unmapErr := munmapQueryReadyBaseFile(mapping)
		closeErr := file.Close()
		return errors.Join(unmapErr, closeErr)
	}
	base, err := openQueryReadyBaseGeneration(data, expected, true, release, opts)
	if err != nil {
		_ = release()
		return nil, err
	}
	base.Stats.OpenTime = time.Since(started)
	base.Stats.BytesMapped = int64(len(mapping))
	return base, nil
}

func queryReadyGenerationFileRange(file *os.File, offset, length int64) (int, error) {
	if file == nil || offset < 0 || length < 0 || (length == 0 && offset != 0) {
		return 0, os.ErrInvalid
	}
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	size := info.Size()
	if length == 0 {
		length = size
	}
	if length <= 0 || offset > size || length > size-offset || length > int64(math.MaxInt) {
		return 0, fmt.Errorf("offset=%d length=%d file_bytes=%d: %w", offset, length, size, os.ErrInvalid)
	}
	return int(length), nil
}

func openQueryReadyBaseGeneration(data []byte, expected QueryReadyBaseIdentity, mapped bool, release func() error, opts QueryReadyBaseOpenOptions) (*QueryReadyBaseGeneration, error) {
	started := time.Now()
	if err := validateQueryReadyBaseIdentity(expected); err != nil {
		return nil, err
	}
	if len(data) < queryReadyBaseHeaderBytes {
		return nil, fmt.Errorf("typedcolumn: query-ready base bytes=%d shorter than header=%d", len(data), queryReadyBaseHeaderBytes)
	}
	if got := binary.LittleEndian.Uint32(data[0:4]); got != queryReadyBaseMagic {
		return nil, fmt.Errorf("typedcolumn: invalid query-ready base magic 0x%x", got)
	}
	if got := binary.LittleEndian.Uint16(data[4:6]); got != queryReadyBaseVersion {
		return nil, fmt.Errorf("typedcolumn: unsupported query-ready base version %d", got)
	}
	if binary.LittleEndian.Uint16(data[6:8]) != 0 || binary.LittleEndian.Uint32(data[60:64]) != 0 {
		return nil, errors.New("typedcolumn: query-ready base reserved header bytes are nonzero")
	}
	if got, want := binary.LittleEndian.Uint32(data[52:56]), queryReadyBaseHeaderChecksum(data[:queryReadyBaseHeaderBytes]); got != want {
		return nil, fmt.Errorf("typedcolumn: query-ready base header checksum=%08x want %08x", got, want)
	}
	identity := QueryReadyBaseIdentity{Generation: binary.LittleEndian.Uint64(data[8:16])}
	copy(identity.SchemaHash[:], data[16:48])
	if identity.Generation != expected.Generation {
		return nil, fmt.Errorf("typedcolumn: query-ready base generation=%d want %d", identity.Generation, expected.Generation)
	}
	if identity.SchemaHash != expected.SchemaHash {
		return nil, fmt.Errorf("typedcolumn: query-ready base schema hash=%x want %x", identity.SchemaHash, expected.SchemaHash)
	}
	partCount := uint64(binary.LittleEndian.Uint32(data[48:52]))
	if partCount > uint64((math.MaxInt-queryReadyBaseHeaderBytes)/queryReadyBasePartEntryBytes) {
		return nil, fmt.Errorf("typedcolumn: query-ready base part count=%d exceeds host bounds", partCount)
	}
	tableEnd := queryReadyBaseHeaderBytes + int(partCount)*queryReadyBasePartEntryBytes
	if tableEnd > len(data) {
		return nil, fmt.Errorf("typedcolumn: query-ready base part table bytes=%d exceed image bytes=%d", tableEnd, len(data))
	}
	table := data[queryReadyBaseHeaderBytes:tableEnd]
	if got, want := crc.ChecksumCastagnoli(table), binary.LittleEndian.Uint32(data[56:60]); got != want {
		return nil, fmt.Errorf("typedcolumn: query-ready base table checksum=%08x want %08x", got, want)
	}
	payloadOffset64 := binary.LittleEndian.Uint64(data[64:72])
	totalBytes64 := binary.LittleEndian.Uint64(data[72:80])
	if totalBytes64 != uint64(len(data)) {
		return nil, fmt.Errorf("typedcolumn: query-ready base total bytes=%d want provided bytes=%d", totalBytes64, len(data))
	}
	if payloadOffset64 > uint64(len(data)) || payloadOffset64 < uint64(tableEnd) || payloadOffset64%queryReadyBasePayloadAlignment != 0 {
		return nil, fmt.Errorf("typedcolumn: query-ready base payload offset=%d invalid for table_end=%d total=%d", payloadOffset64, tableEnd, len(data))
	}
	if !opts.SkipPayloadChecksums {
		if err := queryReadyBaseValidateZeroPadding(data[tableEnd:int(payloadOffset64)], "header"); err != nil {
			return nil, err
		}
	}
	bytesValidated := int64(len(data))
	if opts.SkipPayloadChecksums {
		bytesValidated = queryReadyBaseHeaderBytes + int64(len(table))
	}
	stats := QueryReadyBaseOpenStats{
		Mapped:         mapped,
		BytesRead:      int64(len(data)),
		BytesDecoded:   queryReadyBaseHeaderBytes + int64(len(table)),
		BytesValidated: bytesValidated,
	}
	if mapped {
		stats.BytesMapped = int64(len(data))
	}
	type partOpenSpec struct {
		sourceGeneration      uint64
		partID                uint64
		offset                int
		rows                  int
		manifestBytes         int
		primaryIDBase         int64
		primaryIDMode         QueryReadyPrimaryIDMode
		partBytes             []byte
		wantChecksum          [sha256.Size]byte
		executionBytes        []byte
		wantExecutionChecksum [sha256.Size]byte
	}
	specs := make([]partOpenSpec, int(partCount))
	previousEnd := int(payloadOffset64)
	var previousSource, previousPart uint64
	for i := 0; i < int(partCount); i++ {
		entry := table[i*queryReadyBasePartEntryBytes : (i+1)*queryReadyBasePartEntryBytes]
		sourceGeneration := binary.LittleEndian.Uint64(entry[0:8])
		partID := binary.LittleEndian.Uint64(entry[8:16])
		offset64 := binary.LittleEndian.Uint64(entry[16:24])
		length64 := binary.LittleEndian.Uint64(entry[24:32])
		rows64 := binary.LittleEndian.Uint64(entry[32:40])
		manifest64 := binary.LittleEndian.Uint64(entry[40:48])
		primaryIDBase := int64(binary.LittleEndian.Uint64(entry[80:88]))
		primaryIDMode := QueryReadyPrimaryIDMode(entry[88])
		executionOffset64 := binary.LittleEndian.Uint64(entry[96:104])
		executionLength64 := binary.LittleEndian.Uint64(entry[104:112])
		if slices.ContainsFunc(entry[64:80], func(value byte) bool { return value != 0 }) ||
			slices.ContainsFunc(entry[89:96], func(value byte) bool { return value != 0 }) ||
			slices.ContainsFunc(entry[128:144], func(value byte) bool { return value != 0 }) {
			return nil, fmt.Errorf("typedcolumn: query-ready base part[%d] reserved entry bytes are nonzero", i)
		}
		if err := validateQueryReadyPrimaryIDMetadata(primaryIDMode, primaryIDBase, int64(rows64)); err != nil {
			return nil, fmt.Errorf("typedcolumn: query-ready base part[%d] primary IDs: %w", i, err)
		}
		if sourceGeneration == 0 || sourceGeneration > identity.Generation {
			return nil, fmt.Errorf("typedcolumn: query-ready base part[%d] source generation=%d invalid for base generation=%d", i, sourceGeneration, identity.Generation)
		}
		if i > 0 && (sourceGeneration < previousSource || (sourceGeneration == previousSource && partID <= previousPart)) {
			return nil, fmt.Errorf("typedcolumn: query-ready base part[%d] dependency order is not strictly increasing", i)
		}
		if offset64 > math.MaxInt || length64 > math.MaxInt || rows64 > math.MaxInt || manifest64 > math.MaxInt || executionOffset64 > math.MaxInt || executionLength64 > math.MaxInt {
			return nil, fmt.Errorf("typedcolumn: query-ready base part[%d] fields exceed host bounds", i)
		}
		offset, length := int(offset64), int(length64)
		if offset < previousEnd || offset%columnPartImageSectionAlignment != 0 || length < ColumnPartImageManifestHeaderBytes || length > len(data)-offset {
			return nil, fmt.Errorf("typedcolumn: query-ready base part[%d] offset=%d length=%d invalid for previous_end=%d total=%d", i, offset, length, previousEnd, len(data))
		}
		if !opts.SkipPayloadChecksums {
			if err := queryReadyBaseValidateZeroPadding(data[previousEnd:offset], fmt.Sprintf("before part[%d]", i)); err != nil {
				return nil, err
			}
		}
		executionOffset, executionLength := int(executionOffset64), int(executionLength64)
		imageEnd := offset + length
		if executionOffset < imageEnd || executionOffset%queryReadyExecutionImagePayloadAlign != 0 || executionLength < queryReadyExecutionImageHeaderBytes || executionLength > len(data)-executionOffset {
			return nil, fmt.Errorf("typedcolumn: query-ready base part[%d] execution offset=%d length=%d invalid for image_end=%d total=%d", i, executionOffset, executionLength, imageEnd, len(data))
		}
		if !opts.SkipPayloadChecksums {
			if err := queryReadyBaseValidateZeroPadding(data[imageEnd:executionOffset], fmt.Sprintf("before part[%d] execution", i)); err != nil {
				return nil, err
			}
		}
		spec := partOpenSpec{
			sourceGeneration: sourceGeneration,
			partID:           partID,
			offset:           offset,
			rows:             int(rows64),
			manifestBytes:    int(manifest64),
			primaryIDBase:    primaryIDBase,
			primaryIDMode:    primaryIDMode,
			partBytes:        data[offset : offset+length],
			executionBytes:   data[executionOffset : executionOffset+executionLength],
		}
		copy(spec.wantChecksum[:], entry[48:80])
		copy(spec.wantExecutionChecksum[:], entry[112:144])
		specs[i] = spec
		previousSource, previousPart = sourceGeneration, partID
		previousEnd = executionOffset + executionLength
	}
	gdOffset64 := binary.LittleEndian.Uint64(data[80:88])
	gdLength64 := binary.LittleEndian.Uint64(data[88:96])
	wantGDCRC := binary.LittleEndian.Uint32(data[96:100])
	for _, b := range data[100:128] {
		if b != 0 {
			return nil, errors.New("typedcolumn: query-ready base reserved global dict header bytes are nonzero")
		}
	}
	var globalDictBytes []byte
	if gdLength64 == 0 {
		if gdOffset64 != 0 || wantGDCRC != 0 {
			return nil, errors.New("typedcolumn: query-ready base nonzero global dict metadata for empty section")
		}
		if previousEnd != len(data) {
			return nil, fmt.Errorf("typedcolumn: query-ready base has %d trailing bytes after final part", len(data)-previousEnd)
		}
	} else {
		if gdOffset64 > math.MaxInt || gdLength64 > math.MaxInt {
			return nil, errors.New("typedcolumn: query-ready base global dict fields exceed host bounds")
		}
		gdOffset, gdLength := int(gdOffset64), int(gdLength64)
		if gdOffset < previousEnd || gdOffset%queryReadyBasePayloadAlignment != 0 || gdLength > len(data)-gdOffset {
			return nil, fmt.Errorf("typedcolumn: query-ready base global dict offset=%d length=%d invalid for previous_end=%d total=%d", gdOffset, gdLength, previousEnd, len(data))
		}
		if !opts.SkipPayloadChecksums {
			if err := queryReadyBaseValidateZeroPadding(data[previousEnd:gdOffset], "before global dict"); err != nil {
				return nil, err
			}
		}
		if gdOffset+gdLength != len(data) {
			return nil, fmt.Errorf("typedcolumn: query-ready base has %d trailing bytes after global dict", len(data)-(gdOffset+gdLength))
		}
		globalDictBytes = data[gdOffset : gdOffset+gdLength]
	}
	parts := make([]QueryReadyBasePartView, len(specs))
	dependencies := make([]QueryReadyBaseDependency, len(specs))
	decodedBytes := make([]int64, len(specs))
	validatePart := func(i int) error {
		spec := &specs[i]
		if !opts.SkipPayloadChecksums {
			gotChecksum := queryReadyBasePartChecksum(spec.partBytes)
			if gotChecksum != spec.wantChecksum {
				return fmt.Errorf("typedcolumn: query-ready base part[%d] checksum=%x want %x", i, gotChecksum, spec.wantChecksum)
			}
		}
		manifestLength, err := ColumnPartImageManifestLength(spec.partBytes[:ColumnPartImageManifestHeaderBytes])
		if err != nil {
			return fmt.Errorf("typedcolumn: query-ready base part[%d] manifest header: %w", i, err)
		}
		if manifestLength != spec.manifestBytes || manifestLength > len(spec.partBytes) {
			return fmt.Errorf("typedcolumn: query-ready base part[%d] manifest bytes=%d want %d", i, manifestLength, spec.manifestBytes)
		}
		image, err := ParseColumnPartImageManifest(spec.partBytes[:manifestLength], len(spec.partBytes))
		if err != nil {
			return fmt.Errorf("typedcolumn: query-ready base part[%d] manifest: %w", i, err)
		}
		image.Bytes = spec.partBytes
		if image.PartID != spec.partID || image.Rows != spec.rows {
			return fmt.Errorf("typedcolumn: query-ready base part[%d] identity part/rows=%d/%d want %d/%d", i, image.PartID, image.Rows, spec.partID, spec.rows)
		}
		// Decode only bounded structural metadata. Encoded column payloads and
		// dictionaries remain mmap-backed and are not decoded or copied.
		// When SkipPayloadChecksums is false, spec.partBytes was already verified
		// above by the 128-bit XXH3 part checksum, so skip redundant per-section
		// CRC32 passes here.
		if err := validateQueryReadyBasePartStructuresVerified(image); err != nil {
			return fmt.Errorf("typedcolumn: query-ready base part[%d] validate structures: %w", i, err)
		}
		if !opts.SkipPayloadChecksums {
			if got := queryReadyBasePartChecksum(spec.executionBytes); got != spec.wantExecutionChecksum {
				return fmt.Errorf("typedcolumn: query-ready base part[%d] execution checksum=%x want %x", i, got, spec.wantExecutionChecksum)
			}
		}
		execution, err := parseQueryReadyExecutionImage(spec.executionBytes, image.Rows)
		if err != nil {
			return fmt.Errorf("typedcolumn: query-ready base part[%d] execution image: %w", i, err)
		}
		dependency := QueryReadyBaseDependency{SourceGeneration: spec.sourceGeneration, PartID: spec.partID, Rows: image.Rows, ImageBytes: len(spec.partBytes), ImageChecksum: spec.wantChecksum, PrimaryIDMode: spec.primaryIDMode, PrimaryIDBase: spec.primaryIDBase}
		dependencies[i] = dependency
		parts[i] = QueryReadyBasePartView{Dependency: dependency, Offset: spec.offset, Image: image, Execution: execution}
		decodedBytes[i] = int64(manifestLength + queryReadyBaseStructuralBytes(image))
		return nil
	}
	var (
		globalDicts map[string]queryReadyPersistedGlobalDictView
		gdErr       error
		gdWG        sync.WaitGroup
	)
	if len(globalDictBytes) > 0 {
		crcWorkers := runtime.GOMAXPROCS(0)
		gdWG.Add(1)
		go func() {
			defer gdWG.Done()
			if !opts.SkipPayloadChecksums {
				if got := parallelCRC32C(globalDictBytes, crcWorkers); got != wantGDCRC {
					gdErr = fmt.Errorf("typedcolumn: query-ready base global dict checksum=%08x want %08x", got, wantGDCRC)
					return
				}
			}
			globalDicts, gdErr = parseQueryReadyGlobalDictSection(globalDictBytes, len(parts))
		}()
	}
	defer gdWG.Wait()
	workers := runtime.GOMAXPROCS(0)
	if workers > len(specs) {
		workers = len(specs)
	}
	if workers <= 1 {
		for i := range specs {
			if err := validatePart(i); err != nil {
				return nil, err
			}
		}
	} else {
		errs := make([]error, len(specs))
		var nextIdx atomic.Int64
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for {
					i := int(nextIdx.Add(1) - 1)
					if i >= len(specs) {
						return
					}
					if err := validatePart(i); err != nil {
						errs[i] = err
					}
				}
			}()
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				return nil, err
			}
		}
	}
	for i := range parts {
		stats.Parts++
		stats.Rows += int64(parts[i].Image.Rows)
		stats.BytesDecoded += decodedBytes[i]
		stats.ExecutionBytes += int64(len(specs[i].executionBytes))
		stats.ExecutionColumns += len(parts[i].Execution.columns)
	}
	gdWG.Wait()
	if gdErr != nil {
		return nil, gdErr
	}
	stats.ValidationTime = time.Since(started)
	stats.OpenTime = stats.ValidationTime
	return &QueryReadyBaseGeneration{Identity: identity, Dependencies: dependencies, Parts: parts, GlobalDicts: globalDicts, Stats: stats, data: data, release: release}, nil
}

// validateQueryReadyBasePartStructures validates the metadata and physical
// layout needed to publish a query-ready direct view, including per-section
// layout-contract CRC32 verification. It deliberately does not attach block
// payloads: variable-width attachment decodes global offsets and re-encodes
// every block, turning open into an O(payload) allocation path.
func validateQueryReadyBasePartStructures(image ColumnPartImage) error {
	return validateQueryReadyBasePartStructuresWithChecksum(image, true)
}

// validateQueryReadyBasePartStructuresVerified validates all structural,
// bounds, offset, descriptor, dictionary, and block-boundary invariants for a
// part image whose full byte payload has already been verified by the QRBG
// 128-bit XXH3 part checksum, skipping redundant per-section CRC32 passes.
func validateQueryReadyBasePartStructuresVerified(image ColumnPartImage) error {
	return validateQueryReadyBasePartStructuresWithChecksum(image, false)
}

func validateQueryReadyBasePartStructuresWithChecksum(image ColumnPartImage, verifySectionChecksums bool) error {
	if image.TotalBytes() == 0 {
		return errors.New("typedcolumn: empty part image")
	}
	if err := image.validateForRead(); err != nil {
		return err
	}
	descriptorSection, err := image.singleSection(ColumnPartImageSectionDescriptor)
	if err != nil {
		return err
	}
	descriptorRaw := image.sectionBytes(descriptorSection)
	desc, columns, err := decodeColumnPartDescriptorSection(descriptorRaw)
	if err != nil {
		return err
	}
	if desc.PartID != image.PartID {
		return fmt.Errorf("typedcolumn: descriptor part id=%d manifest part id=%d", desc.PartID, image.PartID)
	}
	if desc.RowCount != image.Rows {
		return fmt.Errorf("typedcolumn: descriptor rows=%d manifest rows=%d", desc.RowCount, image.Rows)
	}
	sortKey, err := decodeSortKeyMetadataSection(image)
	if err != nil {
		return err
	}
	desc.SortKey = sortKey
	marks, err := decodeSortKeyMarksSection(image)
	if err != nil {
		return err
	}
	if err := validateDecodedSortKeyMarks(desc, marks); err != nil {
		return err
	}
	if err := validateColumnDataSectionsForColumns(image, columns); err != nil {
		return err
	}
	if err := restoreColumnDefinitionCompressionFromImageSections(image, columns); err != nil {
		return err
	}
	contractSection, err := image.LayoutContractSection()
	if err != nil {
		return err
	}
	if _, err := certifyColumnPartLayoutContract(image, desc, columns, descriptorRaw, image.sectionBytes(contractSection), verifySectionChecksums); err != nil {
		return fmt.Errorf("certify layout: %w", err)
	}
	for _, columnDesc := range desc.Columns {
		column, ok := columns[columnDesc.Name]
		if !ok {
			return fmt.Errorf("typedcolumn: descriptor column %s missing decoded column", columnDesc.Name)
		}
		switch column.Definition.Encoding {
		case EncodingRawBytesOffsets:
			offsetsSection, valuesSection, ok := image.columnOffsetsListSections(columnDesc.Name)
			if !ok {
				return fmt.Errorf("typedcolumn: image missing bytes sections %s", columnDesc.Name)
			}
			offsetsRaw := image.sectionBytes(offsetsSection)
			if err := ValidateRawBytesOffsetsSections(offsetsSection, valuesSection, offsetsRaw, image.sectionBytes(valuesSection), image.Rows); err != nil {
				return err
			}
			if err := validateQueryReadyBaseVariableWidthBlocks(columnDesc.Name, column, offsetsRaw, 1); err != nil {
				return err
			}
		case EncodingRawUint32OffsetsList:
			offsetsSection, valuesSection, ok := image.columnOffsetsListSections(columnDesc.Name)
			if !ok {
				return fmt.Errorf("typedcolumn: image missing offsets-list sections %s", columnDesc.Name)
			}
			offsetsRaw := image.sectionBytes(offsetsSection)
			if err := ValidateRawUint32OffsetsListSections(offsetsSection, valuesSection, offsetsRaw, image.sectionBytes(valuesSection), image.Rows); err != nil {
				return err
			}
			if err := validateQueryReadyBaseVariableWidthBlocks(columnDesc.Name, column, offsetsRaw, 4); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateQueryReadyBaseVariableWidthBlocks(name string, column ColumnPartColumn, offsetsRaw []byte, valueWidth int) error {
	for i, block := range column.Blocks {
		first := block.Descriptor.FirstRow
		last := first + block.Descriptor.RowCount
		begin := binary.LittleEndian.Uint64(offsetsRaw[first*8 : first*8+8])
		end := binary.LittleEndian.Uint64(offsetsRaw[last*8 : last*8+8])
		values := end - begin // Global offset validation already proved end >= begin.
		if values > uint64(math.MaxInt/valueWidth) {
			return fmt.Errorf("typedcolumn: image column %s block %d values=%d exceed host bounds", name, i, values)
		}
		offsetsBytes, err := checkedMulInt(block.Descriptor.RowCount+1, 8, "query-ready base block offsets bytes")
		if err != nil {
			return err
		}
		wantStored, err := checkedAddInt(offsetsBytes, int(values)*valueWidth, "query-ready base variable-width block bytes")
		if err != nil {
			return err
		}
		if block.Descriptor.StoredBytes != wantStored {
			return fmt.Errorf("typedcolumn: image column %s block %d stored bytes=%d want %d from global offsets", name, i, block.Descriptor.StoredBytes, wantStored)
		}
	}
	return nil
}

func queryReadyBaseStructuralBytes(image ColumnPartImage) int {
	total := 0
	for _, section := range image.Sections {
		switch section.Kind {
		case ColumnPartImageSectionDescriptor, ColumnPartImageSectionSortKeyMetadata, ColumnPartImageSectionSortKeyMarks, ColumnPartImageSectionLayoutContract:
			total += section.Length
		}
	}
	return total
}

func validateQueryReadyBaseIdentity(identity QueryReadyBaseIdentity) error {
	if identity.Generation == 0 {
		return errors.New("typedcolumn: query-ready base generation is zero")
	}
	if identity.SchemaHash == ([sha256.Size]byte{}) {
		return errors.New("typedcolumn: query-ready base schema hash is zero")
	}
	return nil
}

func queryReadyBaseHeaderChecksum(header []byte) uint32 {
	copyHeader := slices.Clone(header)
	for i := 52; i < 56; i++ {
		copyHeader[i] = 0
	}
	return crc.ChecksumCastagnoli(copyHeader)
}

func gf2MatrixTimes(mat *[32]uint32, vec uint32) uint32 {
	var sum uint32
	for i := 0; vec != 0; i++ {
		if vec&1 != 0 {
			sum ^= mat[i]
		}
		vec >>= 1
	}
	return sum
}

func gf2MatrixSquare(square, mat *[32]uint32) {
	for n := 0; n < 32; n++ {
		square[n] = gf2MatrixTimes(mat, mat[n])
	}
}

// crc32cCombine combines two Castagnoli CRC-32C checksums crc1 = CRC(a) and
// crc2 = CRC(b) (where len(b) == len2) into CRC(a || b) using GF(2) matrix
// squaring. It is bit-exact with crc.ChecksumCastagnoli(append(a, b...)).
func crc32cCombine(crc1, crc2 uint32, len2 int64) uint32 {
	if len2 <= 0 {
		return crc1
	}
	var even, odd [32]uint32
	// Put operator for one zero bit in odd.
	odd[0] = crc.Castagnoli
	row := uint32(1)
	for n := 1; n < 32; n++ {
		odd[n] = row
		row <<= 1
	}
	// Put operator for two zero bits in even.
	gf2MatrixSquare(&even, &odd)
	// Put operator for four zero bits in odd.
	gf2MatrixSquare(&odd, &even)
	// Apply len2 zeros to crc1 (first square puts the operator for one zero byte
	// in even).
	for {
		gf2MatrixSquare(&even, &odd)
		if len2&1 != 0 {
			crc1 = gf2MatrixTimes(&even, crc1)
		}
		len2 >>= 1
		if len2 == 0 {
			break
		}
		gf2MatrixSquare(&odd, &even)
		if len2&1 != 0 {
			crc1 = gf2MatrixTimes(&odd, crc1)
		}
		len2 >>= 1
		if len2 == 0 {
			break
		}
	}
	return crc1 ^ crc2
}

// parallelCRC32C computes the Castagnoli CRC-32C checksum of data, splitting
// large buffers (>= 4 MiB) across up to workers goroutines and combining chunk
// checksums in order via crc32cCombine.
func parallelCRC32C(data []byte, workers int) uint32 {
	if len(data) < 4<<20 || workers <= 1 {
		return crc.ChecksumCastagnoli(data)
	}
	chunks := workers
	if maxChunks := len(data) / (1 << 20); chunks > maxChunks {
		chunks = maxChunks
	}
	if chunks <= 1 {
		return crc.ChecksumCastagnoli(data)
	}
	chunkSize := len(data) / chunks
	crcs := make([]uint32, chunks)
	lens := make([]int64, chunks)
	var wg sync.WaitGroup
	wg.Add(chunks - 1)
	for i := 0; i < chunks; i++ {
		start := i * chunkSize
		end := start + chunkSize
		if i == chunks-1 {
			end = len(data)
		}
		lens[i] = int64(end - start)
		if i == 0 {
			continue
		}
		idx := i
		chunk := data[start:end]
		go func() {
			defer wg.Done()
			crcs[idx] = crc.ChecksumCastagnoli(chunk)
		}()
	}
	crcs[0] = crc.ChecksumCastagnoli(data[:chunkSize])
	wg.Wait()
	combined := crcs[0]
	for i := 1; i < chunks; i++ {
		combined = crc32cCombine(combined, crcs[i], lens[i])
	}
	return combined
}

func queryReadyBaseAlign(value, alignment int) (int, error) {
	if value < 0 || alignment <= 0 {
		return 0, errors.New("typedcolumn: invalid query-ready base alignment")
	}
	remainder := value % alignment
	if remainder == 0 {
		return value, nil
	}
	add := alignment - remainder
	if value > math.MaxInt-add {
		return 0, errors.New("typedcolumn: query-ready base aligned size exceeds host bounds")
	}
	return value + add, nil
}

func queryReadyBaseValidateZeroPadding(data []byte, label string) error {
	for i, value := range data {
		if value != 0 {
			return fmt.Errorf("typedcolumn: query-ready base %s padding byte[%d]=%d want 0", label, i, value)
		}
	}
	return nil
}

// QueryReadyGlobalDictMergeWorkspaceMultiplier bounds the pointer-free raw
// dictionary cursors, remap arrays, and merged column buffers allocated by the
// range-partitioned K-way loser-tree QRGD merger relative to
// EstimateQueryReadyGlobalDictUpperBound.
const QueryReadyGlobalDictMergeWorkspaceMultiplier = int64(3)
