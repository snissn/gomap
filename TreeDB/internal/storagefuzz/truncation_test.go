package storagefuzz_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	treedbdb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/powerlossoracle"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

type truncCodecSpec struct {
	name          string
	compression   treedb.ValueLogCompressionMode
	blockCodec    treedb.ValueLogBlockCodec
	forcePointers bool
}

func truncCodecOff() truncCodecSpec {
	return truncCodecSpec{
		name:          "off",
		compression:   treedb.ValueLogCompressionOff,
		forcePointers: true,
	}
}

func truncCodecLZ4() truncCodecSpec {
	return truncCodecSpec{
		name:          "lz4",
		compression:   treedb.ValueLogCompressionBlock,
		blockCodec:    treedb.ValueLogBlockLZ4,
		forcePointers: true,
	}
}

func truncCodecZSTD() truncCodecSpec {
	return truncCodecSpec{
		name:          "zstd",
		compression:   treedb.ValueLogCompressionBlock,
		blockCodec:    treedb.ValueLogBlockZSTD,
		forcePointers: true,
	}
}

func truncCodecDict() truncCodecSpec {
	return truncCodecSpec{
		name:          "dict",
		compression:   treedb.ValueLogCompressionDict,
		forcePointers: false,
	}
}

type truncScenario struct {
	name         string
	profile      treedb.Profile
	codec        truncCodecSpec
	encrypted    bool
	journalLanes int
	seed         int64
}

func (s truncScenario) buildOptions(dir string, ring treedb.EncryptionKeyRing) treedb.Options {
	opts := treedb.OptionsFor(s.profile, dir)
	opts.ChunkSize = 64 * 1024
	opts.FlushThreshold = 16 << 10
	opts.MemtableShards = 2
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.WALMaxSegmentBytes = 64 * 1024
	if s.profile != treedb.ProfileNoWALFast {
		opts.CommandWALSegmentTargetBytes = 4096
		if s.journalLanes > 0 {
			opts.JournalLanes = s.journalLanes
		}
	}
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.ForcePointers = s.codec.forcePointers
	opts.ValueLog.Compression = s.codec.compression
	if s.codec.compression == treedb.ValueLogCompressionBlock {
		opts.ValueLog.BlockCodec = s.codec.blockCodec
	}
	if s.codec.compression == treedb.ValueLogCompressionDict {
		opts.ValueLog.DictTrain = treedb.TrainConfig{
			TrainBytes:     4 << 10,
			DictBytes:      4 << 10,
			MinRecords:     8,
			MaxRecordBytes: 4 << 10,
			SampleStride:   1,
		}
	}
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	if s.encrypted {
		opts.EncryptionKeyRing = ring
	}
	return opts
}

type truncFileClass string

const (
	truncClassWAL   truncFileClass = "wal"
	truncClassVLog  truncFileClass = "value_vlog"
	truncClassMeta  truncFileClass = "meta_index"
	truncClassManif truncFileClass = "manifest"
)

type truncMutationKind string

const (
	truncMutTrim1Byte         truncMutationKind = "trim_1_byte"
	truncMutMidHeader         truncMutationKind = "mid_header"
	truncMutMidCRC            truncMutationKind = "mid_crc"
	truncMutMidPayload        truncMutationKind = "mid_payload"
	truncMutMidPageCut        truncMutationKind = "mid_page_cut"
	truncMutZeroTail          truncMutationKind = "zero_tail"
	truncMutGarbageTail       truncMutationKind = "garbage_tail"
	truncMutInPlaceCorrupt    truncMutationKind = "in_place_corrupt"
	truncMutCRCRepairedTamper truncMutationKind = "crc_repaired_tamper"
)

type truncTargetFile struct {
	relPath string
	class   truncFileClass
	size    int64
}

type truncMutationPlan struct {
	target    truncTargetFile
	kind      truncMutationKind
	offset    int64 // truncation length or start offset for overwrite
	length    int64 // overwrite length
	recStart  int64 // for CRC-repaired tamper: start of outer CRC-covered record
	recEnd    int64 // for CRC-repaired tamper: end of outer CRC-covered record
	crcOffset int64 // for CRC-repaired tamper: offset of outer CRC32 field
	crcStart  int64 // for CRC-repaired tamper: start of CRC-covered bytes
}

func classifyTruncFile(relSlash string) (truncFileClass, bool) {
	base := filepath.Base(relSlash)
	if isLockFileName(base) {
		return "", false
	}
	switch {
	case strings.HasPrefix(relSlash, "wal/") || strings.Contains(relSlash, "/wal/"):
		if strings.HasSuffix(base, ".log") {
			return truncClassWAL, true
		}
		return "", false
	case strings.HasPrefix(relSlash, "value_vlog/") || strings.Contains(relSlash, "/value_vlog/") ||
		strings.HasPrefix(relSlash, "leaf_vlog/") || strings.Contains(relSlash, "/leaf_vlog/"):
		if strings.HasPrefix(base, "manifest") && strings.HasSuffix(base, ".json") {
			return truncClassManif, true
		}
		return truncClassVLog, true
	case base == "format.json" || strings.HasSuffix(base, ".manifest"):
		return truncClassManif, true
	case strings.HasPrefix(base, "index.db"):
		return truncClassMeta, true
	default:
		return "", false
	}
}

func discoverTruncTargets(t testing.TB, rootDir string) map[truncFileClass][]truncTargetFile {
	t.Helper()
	byClass := make(map[truncFileClass][]truncTargetFile)
	err := filepath.WalkDir(rootDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || isLockFileName(d.Name()) {
			return nil
		}
		rel, err := filepath.Rel(rootDir, path)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		cls, ok := classifyTruncFile(relSlash)
		if !ok {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Size() <= 0 {
			return nil
		}
		byClass[cls] = append(byClass[cls], truncTargetFile{
			relPath: rel,
			class:   cls,
			size:    info.Size(),
		})
		return nil
	})
	if err != nil {
		t.Fatalf("discoverTruncTargets(%s): %v", rootDir, err)
	}
	for cls := range byClass {
		sort.Slice(byClass[cls], func(i, j int) bool {
			return byClass[cls][i].relPath < byClass[cls][j].relPath
		})
	}
	return byClass
}

const (
	truncFixedWALHeaderSize  = 4096
	truncFixedWALWitnessSize = 96
)

type parsedWALTail struct {
	isFixed      bool
	frameCount   int
	frameStart   int64 // start of last extent (fixedWAL) or last segment header (stream)
	payloadStart int64 // start of payload bytes inside last extent/segment
	payloadLen   int64
	frameEnd     int64 // end of last extent/segment
	ok           bool
}

func isAllZeroBytes(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// parseLastWALFrame parses either a fixed-size WAL container (4096B header +
// 96B-witnessed extents) or a stream WAL segment ([len|flags:4][crc:4][payload])
// and returns bounds for the final occupied extent/frame.
func parseLastWALFrame(raw []byte) parsedWALTail {
	if len(raw) >= truncFixedWALHeaderSize && bytes.HasPrefix(raw, []byte("TDBWAL")) {
		capacity := int64(binary.LittleEndian.Uint64(raw[24:32]))
		if capacity == int64(len(raw)) {
			var res parsedWALTail
			res.isFixed = true
			pos := int64(truncFixedWALHeaderSize)
			for pos+truncFixedWALWitnessSize <= capacity {
				probe := raw[pos : pos+truncFixedWALWitnessSize]
				if isAllZeroBytes(probe) {
					break
				}
				length := int64(binary.LittleEndian.Uint64(probe[40:48]))
				end := int64(binary.LittleEndian.Uint64(probe[48:56]))
				if length <= 0 || end <= pos || end > capacity || pos+truncFixedWALWitnessSize+length > end {
					break
				}
				res.frameCount++
				res.frameStart = pos
				res.payloadStart = pos + truncFixedWALWitnessSize
				res.payloadLen = length
				res.frameEnd = end
				res.ok = true
				pos = end
			}
			return res
		}
	}

	// Stream WAL: [len|flags:4][crc:4][payload:len] starting at offset 0.
	var res parsedWALTail
	var pos int64
	for pos+walStreamSegmentHeaderSize <= int64(len(raw)) {
		lengthField := binary.LittleEndian.Uint32(raw[pos : pos+4])
		payloadLen := int64(lengthField & walSegmentLenMask)
		if payloadLen <= 0 || pos+walStreamSegmentHeaderSize+payloadLen > int64(len(raw)) {
			break
		}
		res.frameCount++
		res.frameStart = pos
		res.payloadStart = pos + walStreamSegmentHeaderSize
		res.payloadLen = payloadLen
		res.frameEnd = pos + walStreamSegmentHeaderSize + payloadLen
		res.ok = true
		pos = res.frameEnd
	}
	return res
}

type parsedVLogRec struct {
	recStart   int64
	valLen     int64
	recEnd     int64
	isGrouped  bool
	frameFlags byte
	k          int
	ok         bool
}

// parseVLogRecords parses all complete records in a value_vlog segment file.
func parseVLogRecords(raw []byte) []parsedVLogRec {
	var out []parsedVLogRec
	var pos int64
	for pos+valuelog.HeaderSize <= int64(len(raw)) {
		if raw[pos+4] != valuelog.Version {
			break
		}
		recFlags := raw[pos+5]
		valLen := int64(binary.LittleEndian.Uint32(raw[pos+16 : pos+20]))
		if valLen <= 0 || pos+valuelog.HeaderSize+valLen > int64(len(raw)) {
			break
		}
		rec := parsedVLogRec{
			recStart:  pos,
			valLen:    valLen,
			recEnd:    pos + valuelog.HeaderSize + valLen,
			isGrouped: recFlags&0x01 != 0,
			ok:        true,
		}
		if rec.isGrouped && valLen >= valuelog.FrameHeaderSize && raw[pos+valuelog.HeaderSize] == valuelog.FrameVersion {
			rec.frameFlags = raw[pos+valuelog.HeaderSize+1]
			rec.k = int(raw[pos+valuelog.HeaderSize+2])
		}
		out = append(out, rec)
		pos = rec.recEnd
	}
	return out
}

// selectPreferredVLogRecord picks a record matching expected compression/encryption
// flags when present, falling back to the last parsed record.
func selectPreferredVLogRecord(recs []parsedVLogRec, wantCompressed, wantEncrypted bool) parsedVLogRec {
	if len(recs) == 0 {
		return parsedVLogRec{}
	}
	for i := len(recs) - 1; i >= 0; i-- {
		r := recs[i]
		compOK := !wantCompressed || (r.frameFlags&valuelog.FrameFlagCompressed != 0)
		encOK := !wantEncrypted || (r.frameFlags&valuelog.FrameFlagEncrypted != 0)
		if compOK && encOK {
			return r
		}
	}
	return recs[len(recs)-1]
}

// isExpectedCorruptionErr verifies that err represents a real storage/integrity/
// crypto/manifest/EOF failure rather than an unrelated OS or test-harness error.
func isExpectedCorruptionErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, treedbdb.ErrNoRecoverableMeta) ||
		errors.Is(err, treedb.ErrAuthFailed) ||
		errors.Is(err, treedb.ErrMissingKeyRing) ||
		errors.Is(err, treedb.ErrEncryptionKeyNotFound) ||
		errors.Is(err, valuelog.ErrCorrupt) ||
		errors.Is(err, valuelog.ErrRecordTooLarge) ||
		errors.Is(err, commitlog.ErrCorrupt) ||
		errors.Is(err, commitlog.ErrRecordTooLarge) ||
		errors.Is(err, commitlog.ErrCommandWALTerminalTail) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"corrupt",
		"checksum",
		"mismatch",
		"invalid",
		"eof",
		"exceeds file size",
		"truncated",
		"incomplete",
		"out of range",
		"out of bounds",
		"decode",
		"unmarshal",
		"unexpected end of json",
		"auth",
		"decrypt",
		"decompress",
		"zstd",
		"lz4",
		"snappy",
		"match offset",
		"corrupt input",
		"window size",
		"unexpected literal",
		"extra bits on block",
		"max block size",
		"record too large",
		"dependency",
		"meta page",
		"no recoverable",
		"bad magic",
		"non-contiguous",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

func buildMutationsForTarget(t testing.TB, rootDir string, target truncTargetFile, wantCompressed, wantEncrypted, hasInnerIntegrity bool) []truncMutationPlan {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(rootDir, target.relPath))
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", target.relPath, err)
	}
	n := int64(len(raw))
	if n == 0 {
		return nil
	}

	clampCut := func(off int64) int64 {
		if off < 1 {
			if n > 1 {
				return 1
			}
			return 0
		}
		if off >= n {
			return n - 1
		}
		return off
	}

	var plans []truncMutationPlan
	switch target.class {
	case truncClassWAL:
		tail := parseLastWALFrame(raw)
		if !tail.ok {
			t.Fatalf("could not parse any occupied WAL frame in %s (len=%d)", target.relPath, n)
		}
		if tail.isFixed {
			// Preserve fixedWAL capacity on in-place header/CRC/payload corruption so
			// loadFixedWAL exercises its witness, CRC, and payload decoders rather
			// than short-circuiting on physical file size, plus keep one physical
			// truncation (trim_1_byte) and one clean zero-filled tail extent.
			garbLen := minInt64(64, maxInt64(1, tail.payloadLen/2))
			garbOff := tail.payloadStart + maxInt64(0, tail.payloadLen-garbLen)
			plans = append(plans,
				truncMutationPlan{target: target, kind: truncMutTrim1Byte, offset: n - 1},
				truncMutationPlan{target: target, kind: truncMutInPlaceCorrupt, offset: tail.frameStart + 16, length: 8},
				truncMutationPlan{target: target, kind: truncMutInPlaceCorrupt, offset: tail.frameStart + truncFixedWALWitnessSize - 4, length: 4},
				truncMutationPlan{target: target, kind: truncMutZeroTail, offset: tail.frameStart, length: tail.frameEnd - tail.frameStart},
				truncMutationPlan{target: target, kind: truncMutGarbageTail, offset: garbOff, length: garbLen},
			)
		} else {
			tailLen := minInt64(64, maxInt64(1, tail.payloadLen/2))
			tailOff := maxInt64(0, tail.frameEnd-tailLen)
			plans = append(plans,
				truncMutationPlan{target: target, kind: truncMutTrim1Byte, offset: tail.frameEnd - 1},
				truncMutationPlan{target: target, kind: truncMutMidHeader, offset: clampCut(tail.frameStart + 2)},
				truncMutationPlan{target: target, kind: truncMutMidCRC, offset: clampCut(tail.frameStart + 6)},
				truncMutationPlan{target: target, kind: truncMutMidPayload, offset: clampCut(tail.payloadStart + maxInt64(1, tail.payloadLen/2))},
				truncMutationPlan{target: target, kind: truncMutZeroTail, offset: tailOff, length: tail.frameEnd - tailOff},
				truncMutationPlan{target: target, kind: truncMutGarbageTail, offset: tailOff, length: tail.frameEnd - tailOff},
			)
			if wantEncrypted && tail.payloadLen > 16 {
				// Recompute outer WAL CRC32 after flipping the AEAD tag byte so AEAD
				// authentication itself must catch the tamper with ErrAuthFailed.
				plans = append(plans, truncMutationPlan{
					target:    target,
					kind:      truncMutCRCRepairedTamper,
					offset:    tail.frameEnd - 1,
					length:    1,
					recStart:  tail.frameStart,
					recEnd:    tail.frameEnd,
					crcOffset: tail.frameStart + 4,
					crcStart:  tail.payloadStart,
				})
			}
		}

	case truncClassVLog:
		recs := parseVLogRecords(raw)
		if len(recs) == 0 {
			t.Fatalf("could not parse any value_vlog record in %s (len=%d)", target.relPath, n)
		}
		rec := selectPreferredVLogRecord(recs, wantCompressed, wantEncrypted)
		payloadStart := rec.recStart + valuelog.HeaderSize
		if rec.isGrouped && rec.valLen > valuelog.FrameHeaderSize {
			payloadStart += valuelog.FrameHeaderSize
		}
		midPayloadOff := clampCut(payloadStart + maxInt64(1, (rec.recEnd-payloadStart)/2))
		tailLen := minInt64(64, maxInt64(1, rec.valLen/2))
		tailOff := maxInt64(rec.recStart, rec.recEnd-tailLen)
		plans = append(plans,
			truncMutationPlan{target: target, kind: truncMutTrim1Byte, offset: rec.recEnd - 1},
			truncMutationPlan{target: target, kind: truncMutMidCRC, offset: clampCut(rec.recStart + 2)},
			truncMutationPlan{target: target, kind: truncMutMidHeader, offset: clampCut(rec.recStart + valuelog.HeaderSize + valuelog.FrameHeaderSize/2)},
			truncMutationPlan{target: target, kind: truncMutMidPayload, offset: midPayloadOff},
			truncMutationPlan{target: target, kind: truncMutZeroTail, offset: tailOff, length: rec.recEnd - tailOff},
			truncMutationPlan{target: target, kind: truncMutGarbageTail, offset: tailOff, length: rec.recEnd - tailOff},
		)
		// CRC-repaired payload/tag tamper bypasses the outer record CRC32 so the
		// inner AEAD verifier (encrypted) or ZSTD/Dict stream decoder is exercised.
		// (Uncompressed and raw LZ4 blocks rely on the outer CRC32 for integrity.)
		if hasInnerIntegrity && rec.recEnd-payloadStart > 4 {
			plans = append(plans, truncMutationPlan{
				target:    target,
				kind:      truncMutCRCRepairedTamper,
				offset:    rec.recEnd - 1,
				length:    1,
				recStart:  rec.recStart,
				recEnd:    rec.recEnd,
				crcOffset: rec.recStart,
				crcStart:  rec.recStart + 4,
			})
		}

	case truncClassMeta:
		midPageCut := n - page.PageSize/2
		if midPageCut <= 0 {
			midPageCut = n / 2
		}
		plans = append(plans,
			truncMutationPlan{target: target, kind: truncMutTrim1Byte, offset: n - 1},
			truncMutationPlan{target: target, kind: truncMutMidPageCut, offset: clampCut(midPageCut)},
		)
		// Directly corrupt meta slot 0 (page 0) and meta slot 1 (page 1) in place
		// so dual-meta fallback and double-slot failure paths are genuinely exercised.
		if n >= 2*page.PageSize {
			plans = append(plans,
				truncMutationPlan{target: target, kind: truncMutInPlaceCorrupt, offset: page.PageHeaderSize, length: 64},
				truncMutationPlan{target: target, kind: truncMutInPlaceCorrupt, offset: page.PageSize + page.PageHeaderSize, length: 64},
			)
		}

	case truncClassManif:
		tailLen := minInt64(32, maxInt64(1, n/3))
		tailOff := maxInt64(0, n-tailLen)
		plans = append(plans,
			truncMutationPlan{target: target, kind: truncMutTrim1Byte, offset: n - 1},
			truncMutationPlan{target: target, kind: truncMutMidPayload, offset: clampCut(n / 2)},
			truncMutationPlan{target: target, kind: truncMutZeroTail, offset: tailOff, length: n - tailOff},
			truncMutationPlan{target: target, kind: truncMutGarbageTail, offset: tailOff, length: n - tailOff},
		)
	}
	return plans
}

func applyTruncMutation(t testing.TB, dir string, plan truncMutationPlan, seed int64) {
	t.Helper()
	fullPath := filepath.Join(dir, plan.target.relPath)
	raw, err := os.ReadFile(fullPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", plan.target.relPath, err)
	}
	switch plan.kind {
	case truncMutTrim1Byte, truncMutMidHeader, truncMutMidCRC, truncMutMidPayload, truncMutMidPageCut:
		cut := plan.offset
		if cut < 0 {
			cut = 0
		}
		if cut > int64(len(raw)) {
			cut = int64(len(raw))
		}
		if err := os.Truncate(fullPath, cut); err != nil {
			t.Fatalf("Truncate(%s, %d): %v", plan.target.relPath, cut, err)
		}
	case truncMutZeroTail:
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
			t.Fatalf("WriteFile(zero_tail %s): %v", plan.target.relPath, err)
		}
	case truncMutGarbageTail, truncMutInPlaceCorrupt:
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
			mask := byte(1 + rng.Intn(255))
			raw[i] ^= mask
		}
		if err := os.WriteFile(fullPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile(%s %s): %v", plan.kind, plan.target.relPath, err)
		}
	case truncMutCRCRepairedTamper:
		if plan.offset < 0 || plan.offset >= int64(len(raw)) || plan.crcOffset+4 > int64(len(raw)) || plan.crcStart > plan.recEnd || plan.recEnd > int64(len(raw)) {
			t.Fatalf("invalid CRC-repaired tamper bounds for %s: plan=%+v fileLen=%d", plan.target.relPath, plan, len(raw))
		}
		raw[plan.offset] ^= 0xA5
		newCRC := crc.Checksum(raw[plan.crcStart:plan.recEnd])
		binary.LittleEndian.PutUint32(raw[plan.crcOffset:plan.crcOffset+4], newCRC)
		if err := os.WriteFile(fullPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile(crc_repaired_tamper %s): %v", plan.target.relPath, err)
		}
	default:
		t.Fatalf("unknown truncMutationKind %q", plan.kind)
	}
}

type truncProbeOutcome struct {
	opened          bool
	openErr         error
	iterErr         error
	revIterErr      error
	getErr          error
	postWriteErr    error
	postReopenErr   error
	gotMap          map[string][]byte
	inconsistentErr error
	panicked        bool
	panicVal        any
	panicStack      string
}

func (o truncProbeOutcome) anyReadOrOpenErr() error {
	for _, err := range []error{o.openErr, o.iterErr, o.revIterErr, o.getErr} {
		if err != nil {
			return err
		}
	}
	return nil
}

// scanForwardChecked scans the entire DB in ascending order, asserting strict
// monotonic key ordering and no duplicates, and closes the iterator before returning.
func scanForwardChecked(db *treedb.DB) (map[string][]byte, []string, error, error) {
	it, err := db.Iterator(nil, nil)
	if err != nil {
		return nil, nil, err, nil
	}
	defer func() {
		_ = it.Close()
	}()
	gotMap := make(map[string][]byte)
	var fwdKeys []string
	var prevKey []byte
	hasPrev := false
	for it.Valid() {
		rawKey := it.Key()
		if hasPrev && bytes.Compare(prevKey, rawKey) >= 0 {
			return nil, nil, nil, fmt.Errorf("forward iterator duplicate or out-of-order key: prev=%q cur=%q", prevKey, rawKey)
		}
		prevKey = append(prevKey[:0], rawKey...)
		hasPrev = true

		k := string(rawKey)
		v := it.Value()
		var vCopy []byte
		if len(v) == 0 {
			vCopy = []byte{}
		} else {
			vCopy = make([]byte, len(v))
			copy(vCopy, v)
		}
		gotMap[k] = vCopy
		fwdKeys = append(fwdKeys, k)
		it.Next()
	}
	if err := it.Error(); err != nil {
		return nil, nil, err, nil
	}
	if err := it.Close(); err != nil {
		return nil, nil, err, nil
	}
	return gotMap, fwdKeys, nil, nil
}

// scanReverseChecked scans the entire DB in descending order and verifies exact
// reverse key order and value parity against (fwdKeys, gotMap).
func scanReverseChecked(db *treedb.DB, fwdKeys []string, gotMap map[string][]byte) (error, error) {
	revIt, err := db.ReverseIterator(nil, nil)
	if err != nil {
		return err, nil
	}
	defer func() {
		_ = revIt.Close()
	}()
	idx := 0
	for revIt.Valid() {
		k := string(revIt.Key())
		v := revIt.Value()
		if idx >= len(fwdKeys) {
			return nil, fmt.Errorf("reverse iterator yielded extra key %q beyond forward count %d", k, len(fwdKeys))
		}
		wantK := fwdKeys[len(fwdKeys)-1-idx]
		if k != wantK {
			return nil, fmt.Errorf("reverse iterator key[%d]=%q want %q", idx, k, wantK)
		}
		if !bytes.Equal(v, gotMap[wantK]) {
			return nil, fmt.Errorf("reverse iterator key %q value len=%d disagrees with forward len=%d", k, len(v), len(gotMap[wantK]))
		}
		idx++
		revIt.Next()
	}
	if err := revIt.Error(); err != nil {
		return err, nil
	}
	if err := revIt.Close(); err != nil {
		return err, nil
	}
	if idx != len(fwdKeys) {
		return nil, fmt.Errorf("reverse iterator key count=%d != forward=%d", idx, len(fwdKeys))
	}
	return nil, nil
}

// probeMutatedDB reopens dir with opts under panic recovery, validates forward
// scan immediately against oracle (so a later error cannot hide corrupt bytes),
// checks exact reverse-order parity and point-Get parity, and optionally
// verifies post-recovery write + Checkpoint + full-map Reopen consistency.
func probeMutatedDB(
	opts treedb.Options,
	knownKeys [][]byte,
	oracle *storagefuzz.HistoryOracle,
	verifyPostWrite bool,
) (res truncProbeOutcome) {
	defer func() {
		if r := recover(); r != nil {
			res.panicked = true
			res.panicVal = r
			res.panicStack = string(debug.Stack())
		}
	}()

	db, err := treedb.Open(opts)
	if err != nil {
		res.openErr = err
		return res
	}
	res.opened = true
	closed := false
	defer func() {
		if !closed && db != nil {
			_ = db.Close()
		}
	}()

	// 1. Forward full scan with strict ordering check.
	gotMap, fwdKeys, iterErr, orderErr := scanForwardChecked(db)
	if orderErr != nil {
		res.inconsistentErr = orderErr
		return res
	}
	if iterErr != nil {
		res.iterErr = iterErr
		return res
	}
	res.gotMap = gotMap

	// Validate completed forward scan immediately against HistoryOracle so a
	// subsequent ReverseIterator or Get error can never mask corrupt bytes.
	if oracle != nil {
		if err := oracle.ValidateRecovered(gotMap, storagefuzz.RecoveryCrash); err != nil {
			res.inconsistentErr = fmt.Errorf("forward scan violates HistoryOracle prefix invariant: %w", err)
			return res
		}
	}

	// 2. Exact reverse-order parity check against forward scan.
	revErr, revInconsist := scanReverseChecked(db, fwdKeys, gotMap)
	if revInconsist != nil {
		res.inconsistentErr = revInconsist
		return res
	}
	if revErr != nil {
		res.revIterErr = revErr
		return res
	}

	// 3. Point Get parity check for every known key.
	for _, k := range knownKeys {
		gotV, err := db.Get(k)
		if err != nil {
			res.getErr = err
			return res
		}
		scanV, inScan := gotMap[string(k)]
		if !inScan {
			if gotV != nil {
				res.inconsistentErr = fmt.Errorf("Get(%q) returned len=%d but key absent from Iterator", k, len(gotV))
				return res
			}
		} else {
			if gotV == nil || !bytes.Equal(gotV, scanV) {
				res.inconsistentErr = fmt.Errorf("Get(%q) len=%d disagrees with Iterator len=%d", k, len(gotV), len(scanV))
				return res
			}
		}
	}

	if !verifyPostWrite {
		return res
	}

	// 4. Post-recovery write + Checkpoint + Close + full-map Reopen consistency check.
	markerKey := []byte("trunc/post-recovery-marker")
	markerVal := bytes.Repeat([]byte("M"), 256)
	if err := db.SetSync(markerKey, markerVal); err != nil {
		res.postWriteErr = err
		return res
	}
	if err := db.Checkpoint(); err != nil {
		res.postWriteErr = err
		return res
	}
	if err := db.Close(); err != nil {
		res.postWriteErr = err
		return res
	}
	closed = true

	reopened, err := treedb.Open(opts)
	if err != nil {
		res.postReopenErr = err
		return res
	}
	reopenedClosed := false
	defer func() {
		if !reopenedClosed && reopened != nil {
			_ = reopened.Close()
		}
	}()

	afterMap, _, afterIterErr, afterOrderErr := scanForwardChecked(reopened)
	if afterOrderErr != nil {
		res.postReopenErr = fmt.Errorf("post-reopen order violation: %w", afterOrderErr)
		return res
	}
	if afterIterErr != nil {
		res.postReopenErr = fmt.Errorf("post-reopen scan: %w", afterIterErr)
		return res
	}
	wantAfter := storagefuzz.NewModel()
	for ks, v := range gotMap {
		wantAfter.Set([]byte(ks), v)
	}
	wantAfter.Set(markerKey, markerVal)
	if err := wantAfter.EqualMap(afterMap); err != nil {
		res.postReopenErr = fmt.Errorf("post-reopen full map mismatch: %w", err)
		return res
	}
	if err := reopened.Close(); err != nil {
		res.postReopenErr = err
		return res
	}
	reopenedClosed = true
	return res
}

type truncFixture struct {
	walSnapDir     string
	walModel       *powerlossoracle.Model
	closedDir      string
	closedModel    *powerlossoracle.Model
	walOracle      *storagefuzz.HistoryOracle // floor = Checkpoint #2
	closedOracle   *storagefuzz.HistoryOracle // floor = final Close (exact latest)
	metaSlotOracle *storagefuzz.HistoryOracle // floor = Checkpoint #1 (allows dual-meta fallback)
	ckpt1Model     *storagefuzz.Model         // state at Checkpoint #1
	knownKeys      [][]byte
	ring           treedb.EncryptionKeyRing
}

func materializeTruncClone(t testing.TB, model *powerlossoracle.Model, label string) (string, func()) {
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
	// Register immediately so even a t.Fatalf before explicit release never leaks
	// process-global identity overrides.
	t.Cleanup(release)
	return cloneDir, release
}

// buildTruncFixture populates a real DB with two distinct checkpoints (populating
// both dual meta slots 0 and 1), pointer-backed compressible/structured values
// that trigger grouped compression/dict training, and an uncheckpointed WAL tail
// (with concurrent multi-lane writes when JournalLanes > 1).
func buildTruncFixture(t testing.TB, sc truncScenario, stress bool) truncFixture {
	t.Helper()
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_GC", "1")

	var ring treedb.EncryptionKeyRing
	if sc.encrypted {
		ring = newEncryptionTestKeyRing(t, 1, byte(0x31+(sc.seed&0x3f)))
	}

	srcDir := t.TempDir()
	opts := sc.buildOptions(srcDir, ring)
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("%s: Open(src): %v", sc.name, err)
	}
	t.Cleanup(func() {
		if db != nil {
			_ = db.Close()
		}
	})
	verifyResolvedProfile(t, db, sc.profile, sc.name+"/seed")

	walOracle := storagefuzz.NewHistoryOracle()
	closedOracle := storagefuzz.NewHistoryOracle()
	metaSlotOracle := storagefuzz.NewHistoryOracle()

	recordSetAll := func(k, v []byte) {
		walOracle.RecordSet(k, v, false)
		closedOracle.RecordSet(k, v, false)
		metaSlotOracle.RecordSet(k, v, false)
	}
	recordBatchAll := func(ops []storagefuzz.BatchOp) {
		walOracle.RecordBatch(ops, false)
		closedOracle.RecordBatch(ops, false)
		metaSlotOracle.RecordBatch(ops, false)
	}

	var knownKeys [][]byte
	seenKey := make(map[string]struct{})
	trackKey := func(k []byte) {
		ks := string(k)
		if _, ok := seenKey[ks]; !ok {
			seenKey[ks] = struct{}{}
			knownKeys = append(knownKeys, append([]byte(nil), k...))
		}
	}

	// Phase 1: Batch-write diverse keys (empty, inline, compressible pointer-backed)
	// and Checkpoint #1 so meta slot 0 and compressed value_vlog frames are populated.
	p1Count := 12
	if stress {
		p1Count = 16
	}
	p1Batch := db.NewBatch()
	var p1Ops []storagefuzz.BatchOp
	for i := 0; i < p1Count; i++ {
		k := []byte(fmt.Sprintf("trunc/p1/%03d", i))
		trackKey(k)
		var vd storagefuzz.ValueDesc
		switch {
		case i == 0:
			vd = storagefuzz.ValueDesc{Class: storagefuzz.ValEmpty}
		case i%4 == 1:
			vd = storagefuzz.ValueDesc{
				Class:   storagefuzz.ValInline,
				Pattern: storagefuzz.ValPatternStructured,
				Seed:    uint16((int(sc.seed) + i*37) & 0xffff),
				Length:  24,
			}
		default:
			// Compressible/structured 1 KiB+ payloads so LZ4/ZSTD/Dict actually compress.
			vd = storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogMedium,
				Pattern: storagefuzz.ValuePattern(i % 2),
				Seed:    uint16((int(sc.seed) + i*37) & 0xffff),
				Length:  uint32(1024 + (i%3)*512),
			}
		}
		if err := p1Batch.Set(k, vd.Materialize()); err != nil {
			_ = p1Batch.Close()
			t.Fatalf("%s: p1 batch.Set(%q): %v", sc.name, k, err)
		}
		p1Ops = append(p1Ops, storagefuzz.BatchOp{Kind: storagefuzz.BatchSet, Key: k, Value: vd})
	}
	if err := p1Batch.WriteSync(); err != nil {
		_ = p1Batch.Close()
		t.Fatalf("%s: p1 batch.WriteSync: %v", sc.name, err)
	}
	_ = p1Batch.Close()
	recordBatchAll(p1Ops)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s: p1 Checkpoint: %v", sc.name, err)
	}
	// Dictionary training and publication run asynchronously; wait for an
	// active dictionary before writing Phase 2 coverage records so Dict
	// scenarios deterministically emit compressed value_vlog frames.
	if sc.codec.compression == treedb.ValueLogCompressionDict {
		deadline := time.Now().Add(10 * time.Second)
		publishedDictID := uint64(0)
		for time.Now().Before(deadline) {
			if stats := db.Stats(); stats != nil {
				if rawID := stats["treedb.cache.vlog_dict.last_applied_dict_id"]; rawID != "" && rawID != "0" {
					if parsed, parseErr := strconv.ParseUint(rawID, 10, 64); parseErr == nil && parsed > 0 {
						publishedDictID = parsed
						break
					}
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		if publishedDictID == 0 {
			t.Fatalf("%s: dictionary did not publish within 10s (stats=%v)", sc.name, db.Stats())
		}
	}
	// Checkpoint #1 is the floor for metaSlotOracle (allows fallback to slot 0).
	metaSlotOracle.RecordBarrier("p1/Checkpoint")
	ckpt1Model := metaSlotOracle.Current().Clone()

	// Phase 2: Second batch + delete + Checkpoint #2 so both dual meta slots
	// hold valid distinct checkpoints and dict training (if enabled) has >=8 samples.
	p2Count := 8
	if stress {
		p2Count = 12
	}
	p2Batch := db.NewBatch()
	var p2Ops []storagefuzz.BatchOp
	for i := 0; i < p2Count; i++ {
		k := []byte(fmt.Sprintf("trunc/p2/%03d", i))
		trackKey(k)
		vd := storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValPatternStructured,
			Seed:    uint16((int(sc.seed) + 500 + i*19) & 0xffff),
			Length:  uint32(1024 + (i%3)*256),
		}
		if err := p2Batch.Set(k, vd.Materialize()); err != nil {
			_ = p2Batch.Close()
			t.Fatalf("%s: p2 batch.Set: %v", sc.name, err)
		}
		p2Ops = append(p2Ops, storagefuzz.BatchOp{Kind: storagefuzz.BatchSet, Key: k, Value: vd})
	}
	delKey := []byte("trunc/p1/002")
	if err := p2Batch.Delete(delKey); err != nil {
		_ = p2Batch.Close()
		t.Fatalf("%s: p2 batch.Delete: %v", sc.name, err)
	}
	p2Ops = append(p2Ops, storagefuzz.BatchOp{Kind: storagefuzz.BatchDelete, Key: delKey})
	if err := p2Batch.WriteSync(); err != nil {
		_ = p2Batch.Close()
		t.Fatalf("%s: p2 batch.WriteSync: %v", sc.name, err)
	}
	_ = p2Batch.Close()
	recordBatchAll(p2Ops)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s: p2 Checkpoint: %v", sc.name, err)
	}
	// Checkpoint #2 is the strict durability floor for walOracle (WAL recovery
	// can never silently lose Phase 1 + Phase 2 checkpointed data).
	walOracle.RecordBarrier("p2/Checkpoint")

	// Phase 3: Uncheckpointed tail commits (including a 36 KiB lane-fanout value)
	// so Command WAL segments have multiple real occupied frames on disk.
	for i := 0; i < 3; i++ {
		k := []byte(fmt.Sprintf("trunc/tail/%02d", i))
		trackKey(k)
		v := storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogMedium,
			Pattern: storagefuzz.ValPatternCompressible,
			Seed:    uint16((int(sc.seed) + 900 + i*53) & 0xffff),
			Length:  1024,
		}.Materialize()
		if err := db.SetSync(k, v); err != nil {
			t.Fatalf("%s: tail SetSync(%d): %v", sc.name, i, err)
		}
		recordSetAll(k, v)
	}
	largeKey := []byte("trunc/tail/large-36k")
	trackKey(largeKey)
	largeVal := storagefuzz.ValueDesc{
		Class:   storagefuzz.ValLargeLaneFanout,
		Pattern: storagefuzz.ValPatternCompressible,
		Seed:    uint16((sc.seed + 1337) & 0xffff),
		Length:  storagefuzz.LargeLaneFanoutValueBytes,
	}.Materialize()
	if err := db.SetSync(largeKey, largeVal); err != nil {
		t.Fatalf("%s: tail SetSync(large-36k): %v", sc.name, err)
	}
	recordSetAll(largeKey, largeVal)

	// Snapshot the live directory BEFORE final Checkpoint/Close for WAL mutations.
	var walSnapDir string
	var walModel *powerlossoracle.Model
	if sc.profile != treedb.ProfileNoWALFast {
		walModel, err = powerlossoracle.Capture(srcDir)
		if err != nil {
			t.Fatalf("%s: powerlossoracle.Capture(wal): %v", sc.name, err)
		}
		walSnapDir = filepath.Join(t.TempDir(), "wal_snap")
		if err := walModel.MaterializeStable(walSnapDir); err != nil {
			t.Fatalf("%s: MaterializeStable(wal_snap): %v", sc.name, err)
		}
		// Intact WAL positive control: must reopen cleanly and recover exact latest state.
		walPosDir, releaseWALPos := materializeTruncClone(t, walModel, "baseline_wal")
		walPosRes := probeMutatedDB(sc.buildOptions(walPosDir, ring), knownKeys, walOracle, false)
		releaseWALPos()
		if walPosRes.panicked {
			t.Fatalf("%s: baseline WAL reopen panicked: %v\n%s", sc.name, walPosRes.panicVal, walPosRes.panicStack)
		}
		if err := walPosRes.anyReadOrOpenErr(); err != nil {
			t.Fatalf("%s: baseline WAL reopen failed: %v", sc.name, err)
		}
		if walPosRes.inconsistentErr != nil {
			t.Fatalf("%s: baseline WAL reopen inconsistent: %v", sc.name, walPosRes.inconsistentErr)
		}
		if err := walOracle.ValidateRecovered(walPosRes.gotMap, storagefuzz.RecoveryClean); err != nil {
			t.Fatalf("%s: baseline WAL reopen clean parity mismatch: %v", sc.name, err)
		}
	}

	// Final Checkpoint + clean Close for value_vlog / meta / manifest mutations.
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("%s: final Checkpoint: %v", sc.name, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("%s: final Close: %v", sc.name, err)
	}
	db = nil
	closedOracle.RecordBarrier("final/Close")

	closedModel, err := powerlossoracle.Capture(srcDir)
	if err != nil {
		t.Fatalf("%s: powerlossoracle.Capture(closed): %v", sc.name, err)
	}

	// Baseline positive control on closedDir: intact clone with preserved physical
	// identities must reopen cleanly and match the exact latest state.
	baseClone, releaseBase := materializeTruncClone(t, closedModel, "baseline_closed")
	baseRes := probeMutatedDB(sc.buildOptions(baseClone, ring), knownKeys, closedOracle, false)
	releaseBase()
	if baseRes.panicked {
		t.Fatalf("%s: baseline closed reopen panicked: %v\n%s", sc.name, baseRes.panicVal, baseRes.panicStack)
	}
	if err := baseRes.anyReadOrOpenErr(); err != nil {
		t.Fatalf("%s: baseline closed reopen failed: %v", sc.name, err)
	}
	if baseRes.inconsistentErr != nil {
		t.Fatalf("%s: baseline closed reopen inconsistent: %v", sc.name, baseRes.inconsistentErr)
	}
	if err := closedOracle.ValidateRecovered(baseRes.gotMap, storagefuzz.RecoveryClean); err != nil {
		t.Fatalf("%s: baseline closed reopen clean parity mismatch: %v", sc.name, err)
	}

	return truncFixture{
		walSnapDir:     walSnapDir,
		walModel:       walModel,
		closedDir:      srcDir,
		closedModel:    closedModel,
		walOracle:      walOracle,
		closedOracle:   closedOracle,
		metaSlotOracle: metaSlotOracle,
		ckpt1Model:     ckpt1Model,
		knownKeys:      knownKeys,
		ring:           ring,
	}
}

func runTruncScenarioMatrix(t *testing.T, sc truncScenario, stress bool) {
	t.Helper()
	registerEncryptionGoLeakCheck(t)

	fx := buildTruncFixture(t, sc, stress)

	runPlans := func(label string, model *powerlossoracle.Model, plans []truncMutationPlan, oracle *storagefuzz.HistoryOracle) (openedOK int, failedClosed int) {
		t.Helper()
		for idx, plan := range plans {
			cloneDir, release := materializeTruncClone(t, model, fmt.Sprintf("%s_%02d", label, idx))
			applyTruncMutation(t, cloneDir, plan, sc.seed+int64(idx*97+13))

			opts := sc.buildOptions(cloneDir, fx.ring)
			res := probeMutatedDB(opts, fx.knownKeys, oracle, true)
			release()
			if res.panicked {
				t.Fatalf("%s [%s %s cut=%d len=%d]: PANIC during reopen/read: %v\n%s",
					sc.name, plan.target.relPath, plan.kind, plan.offset, plan.length, res.panicVal, res.panicStack)
			}
			if res.inconsistentErr != nil {
				t.Fatalf("%s [%s %s cut=%d len=%d]: SILENT CORRUPTION / INCONSISTENCY: %v",
					sc.name, plan.target.relPath, plan.kind, plan.offset, plan.length, res.inconsistentErr)
			}
			if readErr := res.anyReadOrOpenErr(); readErr != nil {
				if !isExpectedCorruptionErr(readErr) {
					t.Fatalf("%s [%s %s cut=%d len=%d]: unexpected non-corruption error: %v",
						sc.name, plan.target.relPath, plan.kind, plan.offset, plan.length, readErr)
				}
				if plan.kind == truncMutCRCRepairedTamper && sc.encrypted && !errors.Is(readErr, treedb.ErrAuthFailed) {
					t.Fatalf("%s [%s %s]: CRC-repaired encrypted tamper err=%v, want ErrAuthFailed",
						sc.name, plan.target.relPath, plan.kind, readErr)
				}
				failedClosed++
				continue
			}
			if plan.kind == truncMutCRCRepairedTamper {
				t.Fatalf("%s [%s %s]: CRC-repaired tamper unexpectedly succeeded without error",
					sc.name, plan.target.relPath, plan.kind)
			}
			if res.postWriteErr != nil {
				// On mutated value_vlog/leaf_vlog files, Checkpoint's leaf generation
				// scan may legitimately fail closed on a truncated tail even when live
				// keys did not hit the tail offset. Require a real corruption error.
				if label == "vlog" && isExpectedCorruptionErr(res.postWriteErr) {
					failedClosed++
					continue
				}
				t.Fatalf("%s [%s %s cut=%d len=%d]: recovered cleanly but post-recovery write/checkpoint failed: %v",
					sc.name, plan.target.relPath, plan.kind, plan.offset, plan.length, res.postWriteErr)
			}
			if res.postReopenErr != nil {
				t.Fatalf("%s [%s %s cut=%d len=%d]: recovered and checkpointed cleanly but post-recovery reopen failed: %v",
					sc.name, plan.target.relPath, plan.kind, plan.offset, plan.length, res.postReopenErr)
			}
			openedOK++
		}
		return openedOK, failedClosed
	}

	// (a) WAL segment mutations (for WAL-enabled profiles).
	if fx.walSnapDir != "" && fx.walModel != nil {
		walTargets := discoverTruncTargets(t, fx.walSnapDir)[truncClassWAL]
		var occupiedWAL []truncTargetFile
		for _, cand := range walTargets {
			raw, readErr := os.ReadFile(filepath.Join(fx.walSnapDir, cand.relPath))
			if readErr != nil {
				t.Fatalf("%s: ReadFile(%s): %v", sc.name, cand.relPath, readErr)
			}
			if parseLastWALFrame(raw).ok {
				occupiedWAL = append(occupiedWAL, cand)
			}
		}
		if len(occupiedWAL) == 0 {
			t.Fatalf("%s: expected >=1 occupied WAL segment in walSnapDir", sc.name)
		}
		sort.Slice(occupiedWAL, func(i, j int) bool {
			if occupiedWAL[i].size != occupiedWAL[j].size {
				return occupiedWAL[i].size > occupiedWAL[j].size
			}
			return occupiedWAL[i].relPath < occupiedWAL[j].relPath
		})
		limit := 1
		if stress && len(occupiedWAL) > 1 {
			limit = 2
		}
		var walPlans []truncMutationPlan
		for i := 0; i < limit; i++ {
			walPlans = append(walPlans, buildMutationsForTarget(t, fx.walSnapDir, occupiedWAL[i], false, sc.encrypted, sc.encrypted)...)
		}
		runPlans("wal", fx.walModel, walPlans, fx.walOracle)
	}

	// (b) value_vlog segment mutations on closedDir.
	closedTargets := discoverTruncTargets(t, fx.closedDir)
	vlogTargets := closedTargets[truncClassVLog]
	if len(vlogTargets) == 0 {
		t.Fatalf("%s: expected >=1 non-empty value_vlog segment in closedDir", sc.name)
	}
	wantCompressed := sc.codec.compression != treedb.ValueLogCompressionOff
	targetHasExpectedFlags := func(tgt truncTargetFile) bool {
		raw, rErr := os.ReadFile(filepath.Join(fx.closedDir, tgt.relPath))
		if rErr != nil {
			return false
		}
		recs := parseVLogRecords(raw)
		if len(recs) == 0 {
			return false
		}
		rec := selectPreferredVLogRecord(recs, wantCompressed, sc.encrypted)
		if sc.encrypted && rec.frameFlags&valuelog.FrameFlagEncrypted == 0 {
			return false
		}
		if wantCompressed && rec.frameFlags&valuelog.FrameFlagCompressed == 0 {
			return false
		}
		return true
	}
	sort.Slice(vlogTargets, func(i, j int) bool {
		iMatch := targetHasExpectedFlags(vlogTargets[i])
		jMatch := targetHasExpectedFlags(vlogTargets[j])
		if iMatch != jMatch {
			return iMatch
		}
		iMain := strings.Contains(filepath.ToSlash(vlogTargets[i].relPath), "value_vlog/")
		jMain := strings.Contains(filepath.ToSlash(vlogTargets[j].relPath), "value_vlog/")
		if iMain != jMain {
			return iMain
		}
		if vlogTargets[i].size != vlogTargets[j].size {
			return vlogTargets[i].size > vlogTargets[j].size
		}
		return vlogTargets[i].relPath < vlogTargets[j].relPath
	})
	// Verify that our selected value_vlog segment actually carries the expected
	// compression / encryption flags so we know the real decoder is exercised.
	primaryVLogRaw, err := os.ReadFile(filepath.Join(fx.closedDir, vlogTargets[0].relPath))
	if err != nil {
		t.Fatalf("%s: ReadFile(%s): %v", sc.name, vlogTargets[0].relPath, err)
	}
	primaryRecs := parseVLogRecords(primaryVLogRaw)
	if len(primaryRecs) == 0 {
		t.Fatalf("%s: no parseable value_vlog records in %s", sc.name, vlogTargets[0].relPath)
	}
	chosenRec := selectPreferredVLogRecord(primaryRecs, wantCompressed, sc.encrypted)
	if sc.encrypted && chosenRec.frameFlags&valuelog.FrameFlagEncrypted == 0 {
		t.Fatalf("%s: expected encrypted value_vlog frame in %s, got flags=0x%02x", sc.name, vlogTargets[0].relPath, chosenRec.frameFlags)
	}
	if wantCompressed && chosenRec.frameFlags&valuelog.FrameFlagCompressed == 0 {
		t.Fatalf("%s: expected compressed value_vlog frame in %s (codec=%s), got flags=0x%02x", sc.name, vlogTargets[0].relPath, sc.codec.name, chosenRec.frameFlags)
	}

	vlogLimit := 1
	if stress && len(vlogTargets) > 1 {
		vlogLimit = 2
	}
	// Only AEAD-authenticated (encrypted) frames guarantee inner integrity when
	// the outer record CRC is repaired; unencrypted ZSTD/Dict frames disable
	// inner ZSTD checksums (WithEncoderCRC(false)).
	hasInnerIntegrity := sc.encrypted
	var vlogPlans []truncMutationPlan
	for i := 0; i < vlogLimit; i++ {
		vlogPlans = append(vlogPlans, buildMutationsForTarget(t, fx.closedDir, vlogTargets[i], wantCompressed, sc.encrypted, hasInnerIntegrity)...)
	}
	_, vlogFailed := runPlans("vlog", fx.closedModel, vlogPlans, fx.metaSlotOracle)
	if vlogFailed == 0 {
		t.Fatalf("%s: expected referenced value_vlog mutations to fail closed, but all %d opened without error", sc.name, len(vlogPlans))
	}

	// (c) Meta / index / manifest file mutations on closedDir.
	var metaPlans []truncMutationPlan
	for _, tgt := range closedTargets[truncClassMeta] {
		metaPlans = append(metaPlans, buildMutationsForTarget(t, fx.closedDir, tgt, false, sc.encrypted, false)...)
		if !stress {
			break // smoke: primary index.db
		}
	}
	var rootManifPlans []truncMutationPlan
	var auxManifPlans []truncMutationPlan
	for _, tgt := range closedTargets[truncClassManif] {
		ps := buildMutationsForTarget(t, fx.closedDir, tgt, false, sc.encrypted, false)
		if filepath.ToSlash(tgt.relPath) == "format.json" {
			rootManifPlans = append(rootManifPlans, ps...)
		} else {
			auxManifPlans = append(auxManifPlans, ps...)
		}
	}
	if len(metaPlans) == 0 && len(rootManifPlans) == 0 && len(auxManifPlans) == 0 {
		t.Fatalf("%s: expected >=1 meta/index/manifest target in closedDir", sc.name)
	}
	if len(metaPlans) > 0 {
		runPlans("meta", fx.closedModel, metaPlans, fx.metaSlotOracle)
	}
	if len(rootManifPlans) > 0 {
		manifOpened, manifFailed := runPlans("manifest", fx.closedModel, rootManifPlans, fx.closedOracle)
		if manifOpened != 0 || manifFailed != len(rootManifPlans) {
			t.Fatalf("%s: expected all %d root format.json mutations to fail closed, got opened=%d failed=%d",
				sc.name, len(rootManifPlans), manifOpened, manifFailed)
		}
	}
	if len(auxManifPlans) > 0 {
		runPlans("aux_manifest", fx.closedModel, auxManifPlans, fx.closedOracle)
	}

	// (d) Double meta-slot invalidation witness: corrupting BOTH meta pages 0 and 1
	// in index.db MUST fail closed with treedbdb.ErrNoRecoverableMeta.
	if len(closedTargets[truncClassMeta]) > 0 {
		idxTgt := closedTargets[truncClassMeta][0]
		if idxTgt.size >= 2*page.PageSize {
			bothDir, releaseBoth := materializeTruncClone(t, fx.closedModel, "meta_both_slots")
			applyTruncMutation(t, bothDir, truncMutationPlan{target: idxTgt, kind: truncMutInPlaceCorrupt, offset: page.PageHeaderSize, length: 64}, sc.seed+101)
			applyTruncMutation(t, bothDir, truncMutationPlan{target: idxTgt, kind: truncMutInPlaceCorrupt, offset: page.PageSize + page.PageHeaderSize, length: 64}, sc.seed+202)
			bothRes := probeMutatedDB(sc.buildOptions(bothDir, fx.ring), fx.knownKeys, fx.metaSlotOracle, false)
			releaseBoth()
			if bothRes.panicked {
				t.Fatalf("%s: double meta-slot corruption panicked: %v\n%s", sc.name, bothRes.panicVal, bothRes.panicStack)
			}
			if !errors.Is(bothRes.openErr, treedbdb.ErrNoRecoverableMeta) {
				t.Fatalf("%s: double meta-slot corruption openErr=%v, want ErrNoRecoverableMeta", sc.name, bothRes.openErr)
			}
		}
	}

	// (e) Stress-only: randomized byte-offset truncation sweep on primary value_vlog.
	if stress {
		rng := rand.New(rand.NewSource(sc.seed + 77777))
		var randPlans []truncMutationPlan
		for _, tgt := range vlogTargets[:1] {
			for k := 0; k < 6; k++ {
				cut := int64(1 + rng.Int63n(maxInt64(1, tgt.size-1)))
				randPlans = append(randPlans, truncMutationPlan{
					target: tgt,
					kind:   truncMutMidPayload,
					offset: cut,
				})
			}
		}
		runPlans("stress_rand_vlog", fx.closedModel, randPlans, fx.metaSlotOracle)
	}
}

// runWALTailTruncationPositiveWitness proves that genuine WAL tail truncation
// cleanly recovers the exact pre-truncation prefix (never blindly failing closed
// and never losing checkpointed or earlier committed data) and remains writable
// after reopen, while an identifiable mid-frame durable corruption fails closed.
func runWALTailTruncationPositiveWitness(t *testing.T, lanes int) {
	t.Helper()
	registerEncryptionGoLeakCheck(t)
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_GC", "1")

	srcDir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, srcDir)
	opts.ChunkSize = 64 * 1024
	opts.FlushThreshold = 64 << 10
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.JournalLanes = lanes
	opts.CommandWALSegmentTargetBytes = 64 * 1024
	opts.WALMaxSegmentBytes = 64 * 1024
	opts.ValueLog.PointerThreshold = 64
	opts.ValueLog.Compression = treedb.ValueLogCompressionOff

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("lanes=%d Open: %v", lanes, err)
	}
	t.Cleanup(func() {
		if db != nil {
			_ = db.Close()
		}
	})

	oracle := storagefuzz.NewHistoryOracle()
	var knownKeys [][]byte

	// Sealed checkpoint baseline (strict floor for WAL recovery).
	k0 := []byte("wal-witness/seed")
	v0 := bytes.Repeat([]byte("S"), 256)
	if err := db.SetSync(k0, v0); err != nil {
		t.Fatalf("lanes=%d SetSync(seed): %v", lanes, err)
	}
	oracle.RecordSet(k0, v0, false)
	knownKeys = append(knownKeys, k0)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("lanes=%d Checkpoint: %v", lanes, err)
	}
	oracle.RecordBarrier("witness/Checkpoint")

	// Write 4 sequential durable commits into the active WAL without checkpointing.
	for i := 1; i <= 4; i++ {
		k := []byte(fmt.Sprintf("wal-witness/commit-%02d", i))
		v := bytes.Repeat([]byte{byte('A' + i)}, 384)
		if err := db.SetSync(k, v); err != nil {
			t.Fatalf("lanes=%d SetSync(%d): %v", lanes, i, err)
		}
		oracle.RecordSet(k, v, false)
		knownKeys = append(knownKeys, k)
	}

	walModel, err := powerlossoracle.Capture(srcDir)
	if err != nil {
		t.Fatalf("lanes=%d powerlossoracle.Capture: %v", lanes, err)
	}
	snapDir := filepath.Join(t.TempDir(), "wal_witness_snap")
	if err := walModel.MaterializeStable(snapDir); err != nil {
		t.Fatalf("lanes=%d MaterializeStable(snap): %v", lanes, err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("lanes=%d Close: %v", lanes, err)
	}
	db = nil

	walTargets := discoverTruncTargets(t, snapDir)[truncClassWAL]
	if len(walTargets) == 0 {
		t.Fatalf("lanes=%d: expected >=1 non-empty WAL segment", lanes)
	}
	sort.Slice(walTargets, func(i, j int) bool {
		return walTargets[i].size > walTargets[j].size
	})
	var tgt truncTargetFile
	var tail parsedWALTail
	var raw []byte
	for _, cand := range walTargets {
		b, readErr := os.ReadFile(filepath.Join(snapDir, cand.relPath))
		if readErr != nil {
			t.Fatalf("lanes=%d ReadFile(%s): %v", lanes, cand.relPath, readErr)
		}
		parsed := parseLastWALFrame(b)
		if parsed.ok {
			tgt = cand
			tail = parsed
			raw = b
			break
		}
	}
	if !tail.ok {
		t.Fatalf("lanes=%d: could not parse any occupied WAL frame across %d segments", lanes, len(walTargets))
	}

	// 1. Positive witness: cleanly drop the terminal WAL frame at its boundary
	// (zeroing [frameStart..frameEnd) on fixedWAL; truncating at frameStart on
	// stream WAL). Recovery MUST succeed and recover strictly > seed and < all 4 commits.
	cloneDir, release := materializeTruncClone(t, walModel, "wal_witness_cut")
	var plan truncMutationPlan
	if tail.isFixed {
		plan = truncMutationPlan{
			target: tgt,
			kind:   truncMutZeroTail,
			offset: tail.frameStart,
			length: tail.frameEnd - tail.frameStart,
		}
	} else {
		plan = truncMutationPlan{
			target: tgt,
			kind:   truncMutMidPayload,
			offset: tail.frameStart,
		}
	}
	applyTruncMutation(t, cloneDir, plan, 99001+int64(lanes))

	reopenOpts := opts
	reopenOpts.Dir = cloneDir
	res := probeMutatedDB(reopenOpts, knownKeys, oracle, true)
	release()
	if res.panicked {
		t.Fatalf("lanes=%d WAL tail cut panicked: %v\n%s", lanes, res.panicVal, res.panicStack)
	}
	if res.inconsistentErr != nil {
		t.Fatalf("lanes=%d WAL tail cut silent corruption: %v", lanes, res.inconsistentErr)
	}
	if err := res.anyReadOrOpenErr(); err != nil {
		t.Fatalf("lanes=%d WAL tail cut unexpectedly failed closed instead of recovering valid prefix: %v", lanes, err)
	}
	if res.postWriteErr != nil || res.postReopenErr != nil {
		t.Fatalf("lanes=%d WAL tail cut post-recovery write/reopen failed: writeErr=%v reopenErr=%v", lanes, res.postWriteErr, res.postReopenErr)
	}
	if _, ok := res.gotMap[string(k0)]; !ok {
		t.Fatalf("lanes=%d WAL tail cut lost checkpointed seed key %q", lanes, k0)
	}
	if tail.frameCount > 1 && len(res.gotMap) <= 1 {
		t.Fatalf("lanes=%d WAL tail cut unexpectedly dropped all prior WAL commits (got %d keys, frameCount=%d)", lanes, len(res.gotMap), tail.frameCount)
	}
	if len(res.gotMap) >= len(knownKeys) {
		t.Fatalf("lanes=%d WAL tail cut unexpectedly recovered all %d keys despite dropping final frame (isFixed=%v off=%d len=%d fileLen=%d)",
			lanes, len(res.gotMap), tail.isFixed, plan.offset, plan.length, len(raw))
	}

	// 2. Negative witness: mid-frame durable corruption MUST fail closed.
	corruptDir, releaseCorrupt := materializeTruncClone(t, walModel, "wal_witness_durable_corrupt")
	var corruptPlan truncMutationPlan
	if tail.isFixed {
		corruptPlan = truncMutationPlan{
			target: tgt,
			kind:   truncMutInPlaceCorrupt,
			offset: tail.payloadStart + maxInt64(1, tail.payloadLen/2),
			length: minInt64(16, maxInt64(1, tail.payloadLen/2)),
		}
	} else {
		corruptPlan = truncMutationPlan{
			target: tgt,
			kind:   truncMutMidPayload,
			offset: tail.payloadStart + maxInt64(1, tail.payloadLen/2),
		}
	}
	applyTruncMutation(t, corruptDir, corruptPlan, 99501+int64(lanes))
	corruptOpts := opts
	corruptOpts.Dir = corruptDir
	corruptRes := probeMutatedDB(corruptOpts, knownKeys, oracle, false)
	releaseCorrupt()
	if corruptRes.panicked {
		t.Fatalf("lanes=%d durable mid-frame corruption panicked: %v\n%s", lanes, corruptRes.panicVal, corruptRes.panicStack)
	}
	if corruptRes.openErr == nil || !isExpectedCorruptionErr(corruptRes.openErr) {
		t.Fatalf("lanes=%d durable mid-frame corruption openErr=%v, want corruption error", lanes, corruptRes.openErr)
	}
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func TestStorageTruncationSmoke(t *testing.T) {
	smokeScenarios := []truncScenario{
		{
			name:         "durable_off_unenc_4lanes",
			profile:      treedb.ProfileCommandWALDurable,
			codec:        truncCodecOff(),
			encrypted:    false,
			journalLanes: 4,
			seed:         65671001,
		},
		{
			name:         "durable_zstd_enc_4lanes",
			profile:      treedb.ProfileCommandWALDurable,
			codec:        truncCodecZSTD(),
			encrypted:    true,
			journalLanes: 4,
			seed:         65671002,
		},
		{
			name:         "walrelaxed_lz4_unenc_2lanes",
			profile:      treedb.ProfileCommandWALRelaxed,
			codec:        truncCodecLZ4(),
			encrypted:    false,
			journalLanes: 2,
			seed:         65671003,
		},
		{
			name:      "nowalfast_dict_unenc",
			profile:   treedb.ProfileNoWALFast,
			codec:     truncCodecDict(),
			encrypted: false,
			seed:      65671004,
		},
	}

	for _, sc := range smokeScenarios {
		sc := sc
		t.Run(sc.name, func(t *testing.T) {
			runTruncScenarioMatrix(t, sc, false)
		})
	}

	t.Run("wal_tail_truncation_positive_witness_1lane", func(t *testing.T) {
		runWALTailTruncationPositiveWitness(t, 1)
	})
	t.Run("wal_tail_truncation_positive_witness_4lanes", func(t *testing.T) {
		runWALTailTruncationPositiveWitness(t, 4)
	})
}

func TestStorageTruncationStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run storage truncation stress suite")
	}

	profiles := []struct {
		name    string
		profile treedb.Profile
		lanes   int
	}{
		{"durable", treedb.ProfileCommandWALDurable, 4},
		{"walrelaxed", treedb.ProfileCommandWALRelaxed, 4},
		{"nowalfast", treedb.ProfileNoWALFast, 0},
	}
	codecs := []truncCodecSpec{
		truncCodecOff(),
		truncCodecLZ4(),
		truncCodecZSTD(),
		truncCodecDict(),
	}

	for pIdx, p := range profiles {
		p := p
		for cIdx, c := range codecs {
			c := c
			for _, encrypted := range []bool{false, true} {
				encrypted := encrypted
				encLabel := "unenc"
				encBit := 0
				if encrypted {
					encLabel = "enc"
					encBit = 1
				}
				sc := truncScenario{
					name:         fmt.Sprintf("%s_%s_%s", p.name, c.name, encLabel),
					profile:      p.profile,
					codec:        c,
					encrypted:    encrypted,
					journalLanes: p.lanes,
					seed:         int64(65672000 + pIdx*100 + cIdx*10 + encBit),
				}
				t.Run(sc.name, func(t *testing.T) {
					runTruncScenarioMatrix(t, sc, true)
				})
			}
		}
	}
}
