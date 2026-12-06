package collections

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unsafe"
	"weak"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	"github.com/snissn/gomap/TreeDB/internal/txnhistory"
)

// TemplateV1PatchOp selects the field patch operation applied to a template-v1 document.
type TemplateV1PatchOp uint8

const (
	TemplateV1PatchSet TemplateV1PatchOp = iota + 1
	TemplateV1PatchInc
	TemplateV1PatchUnset
	TemplateV1PatchMin
	TemplateV1PatchMax
	TemplateV1PatchMul
	TemplateV1PatchCurrentDate
)

// TemplateV1PatchValueKind identifies the concrete value type stored in TemplateV1PatchValue.
type TemplateV1PatchValueKind uint8

const (
	TemplateV1PatchValueNull TemplateV1PatchValueKind = iota
	TemplateV1PatchValueBool
	TemplateV1PatchValueInt64
	TemplateV1PatchValueFloat64
	TemplateV1PatchValueJSONNumber
	TemplateV1PatchValueString
	TemplateV1PatchValueRawJSON
	TemplateV1PatchValueUint64
	TemplateV1PatchValueBytes
	TemplateV1PatchValueFloat32Vector
)

// TemplateV1PatchValue is a value-typed field payload with zero interface boxing.
type TemplateV1PatchValue struct {
	Kind          TemplateV1PatchValueKind
	Bool          bool
	Int64         int64
	Uint64        uint64
	Float64       float64
	Str           string
	Bytes         []byte
	RawJSON       []byte
	Float32Vector []float32
}

// TemplateV1FieldPatch describes one field mutation ($set, $inc, or $unset).
type TemplateV1FieldPatch struct {
	Path  string
	Op    TemplateV1PatchOp
	Value TemplateV1PatchValue
}

// PatchSetString constructs a $set patch for a string value.
func PatchSetString(path, val string) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchSet,
		Value: TemplateV1PatchValue{
			Kind: TemplateV1PatchValueString,
			Str:  val,
		},
	}
}

// PatchSetInt64 constructs a $set patch for an int64 value.
func PatchSetInt64(path string, val int64) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchSet,
		Value: TemplateV1PatchValue{
			Kind:  TemplateV1PatchValueInt64,
			Int64: val,
		},
	}
}

// PatchSetUint64 constructs a $set patch for a native uint64 value.
func PatchSetUint64(path string, val uint64) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchSet,
		Value: TemplateV1PatchValue{
			Kind:   TemplateV1PatchValueUint64,
			Uint64: val,
		},
	}
}

// PatchSetBytes constructs a $set patch for a native binary []byte value.
func PatchSetBytes(path string, val []byte) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchSet,
		Value: TemplateV1PatchValue{
			Kind:  TemplateV1PatchValueBytes,
			Bytes: val,
		},
	}
}

// PatchSetFloat32Vector constructs a $set patch for a float32 vector value.
func PatchSetFloat32Vector(path string, val []float32) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchSet,
		Value: TemplateV1PatchValue{
			Kind:          TemplateV1PatchValueFloat32Vector,
			Float32Vector: val,
		},
	}
}

// PatchSetFloat64 constructs a $set patch for a float64 value.
func PatchSetFloat64(path string, val float64) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchSet,
		Value: TemplateV1PatchValue{
			Kind:    TemplateV1PatchValueFloat64,
			Float64: val,
		},
	}
}

// PatchSetJSONNumber constructs a $set patch for a validated JSON number literal.
func PatchSetJSONNumber(path, num string) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchSet,
		Value: TemplateV1PatchValue{
			Kind: TemplateV1PatchValueJSONNumber,
			Str:  num,
		},
	}
}

// PatchSetBool constructs a $set patch for a boolean value.
func PatchSetBool(path string, val bool) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchSet,
		Value: TemplateV1PatchValue{
			Kind: TemplateV1PatchValueBool,
			Bool: val,
		},
	}
}

// PatchSetNull constructs a $set patch for JSON null.
func PatchSetNull(path string) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchSet,
		Value: TemplateV1PatchValue{
			Kind: TemplateV1PatchValueNull,
		},
	}
}

// PatchSetRawJSON constructs a $set patch from raw UTF-8 JSON bytes.
func PatchSetRawJSON(path string, raw []byte) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchSet,
		Value: TemplateV1PatchValue{
			Kind:    TemplateV1PatchValueRawJSON,
			RawJSON: raw,
		},
	}
}

// PatchIncInt64 constructs an $inc patch adding delta to a numeric field.
func PatchIncInt64(path string, delta int64) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchInc,
		Value: TemplateV1PatchValue{
			Kind:  TemplateV1PatchValueInt64,
			Int64: delta,
		},
	}
}

// PatchIncFloat64 constructs an $inc patch adding delta to a numeric field.
func PatchIncFloat64(path string, delta float64) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchInc,
		Value: TemplateV1PatchValue{
			Kind:    TemplateV1PatchValueFloat64,
			Float64: delta,
		},
	}
}

// PatchUnset constructs an $unset patch removing a field if present.
func PatchUnset(path string) TemplateV1FieldPatch {
	return TemplateV1FieldPatch{
		Path: path,
		Op:   TemplateV1PatchUnset,
	}
}

// TemplateV1PatchBatchItem targets one document in UpdateTemplateV1PatchBatch.
type TemplateV1PatchBatchItem struct {
	DocumentID []byte
	Patches    []TemplateV1FieldPatch
}

// TemplateV1PatchStats reports execution path counters for template-v1 patching.
type TemplateV1PatchStats struct {
	FastPathSpliced           int64
	TemplateReusedWithoutJSON int64
	NewTemplatePrepared       int64
	UnchangedNoOp             int64
}

func (s *TemplateV1PatchStats) add(other TemplateV1PatchStats) {
	s.FastPathSpliced += other.FastPathSpliced
	s.TemplateReusedWithoutJSON += other.TemplateReusedWithoutJSON
	s.NewTemplatePrepared += other.NewTemplatePrepared
	s.UnchangedNoOp += other.UnchangedNoOp
}

var (
	ErrTemplateV1PatchRequiresTemplateV1 = errors.New("collections: template-v1 patch requires a template-v1 collection")
	ErrTemplateV1PatchNonNumeric         = errors.New("collections: template-v1 $inc target is non-numeric")
	ErrTemplateV1PatchInvalidParent      = errors.New("collections: template-v1 nested patch parent is not an object")
)

type templateV1ParsedPatch struct {
	inlineSegs   [8]string
	segCount     int
	overflowSegs []string
	segs         []string
	patchIdx     int
}

func (p *templateV1ParsedPatch) rawSegs() []string {
	if p.overflowSegs != nil {
		return p.overflowSegs
	}
	return p.inlineSegs[:p.segCount]
}

type templateV1SlotReplacement struct {
	slotIdx  int
	oldStart int
	oldEnd   int
	encStart int
	encEnd   int
}

type templateV1SlotAddition struct {
	field    string
	encStart int
	encEnd   int
}

// TemplateV1PatchScratch holds reusable buffers for zero-allocation hot-path
// slotted TD1D byte-splice patching and field-adding template transitions.
// Not safe for concurrent use.
type TemplateV1PatchScratch struct {
	parsed        []templateV1ParsedPatch
	replacements  []templateV1SlotReplacement
	additions     []templateV1SlotAddition
	nestedRepls   []templateV1SlotReplacement
	encBuf        []byte
	nestedEncBuf  []byte
	tplRawBuf     []byte
	offsets       []int
	nestedOffsets []int
	numBuf        [32]byte
}

func (s *TemplateV1PatchScratch) reset() {
	s.parsed = s.parsed[:0]
	s.replacements = s.replacements[:0]
	s.additions = s.additions[:0]
	s.nestedRepls = s.nestedRepls[:0]
	s.encBuf = s.encBuf[:0]
	s.nestedEncBuf = s.nestedEncBuf[:0]
	s.tplRawBuf = s.tplRawBuf[:0]
	s.offsets = s.offsets[:0]
	s.nestedOffsets = s.nestedOffsets[:0]
}

const templateV1PatchScratchMaxRetainBytes = 64 << 10

type templateV1PatchWorkBuf struct {
	scratch  TemplateV1PatchScratch
	patchDst []byte
}

var templateV1PatchWorkPool = sync.Pool{
	New: func() any {
		return &templateV1PatchWorkBuf{}
	},
}

func acquireTemplateV1PatchWorkBuf() *templateV1PatchWorkBuf {
	return templateV1PatchWorkPool.Get().(*templateV1PatchWorkBuf)
}

func releaseTemplateV1PatchWorkBuf(w *templateV1PatchWorkBuf) {
	if w == nil {
		return
	}
	w.scratch.reset()
	if cap(w.scratch.encBuf) > templateV1PatchScratchMaxRetainBytes {
		w.scratch.encBuf = nil
	}
	if cap(w.scratch.nestedEncBuf) > templateV1PatchScratchMaxRetainBytes {
		w.scratch.nestedEncBuf = nil
	}
	if cap(w.scratch.tplRawBuf) > templateV1PatchScratchMaxRetainBytes {
		w.scratch.tplRawBuf = nil
	}
	if cap(w.patchDst) > templateV1PatchScratchMaxRetainBytes {
		w.patchDst = nil
	} else {
		w.patchDst = w.patchDst[:0]
	}
	clear(w.scratch.parsed[:cap(w.scratch.parsed)])
	clear(w.scratch.additions[:cap(w.scratch.additions)])
	templateV1PatchWorkPool.Put(w)
}

// validateAndParseTemplateV1Patches validates all patches fail-closed and writes
// lexicographically sorted parsed path entries into scratch.parsed.
func validateAndParseTemplateV1Patches(patches []TemplateV1FieldPatch, scratch *TemplateV1PatchScratch) error {
	if len(patches) == 0 {
		return nil
	}
	if cap(scratch.parsed) < len(patches) {
		scratch.parsed = make([]templateV1ParsedPatch, len(patches))
	} else {
		scratch.parsed = scratch.parsed[:len(patches)]
	}
	for i := range patches {
		p := &patches[i]
		if err := validateTemplateV1PatchOpValue(p); err != nil {
			return err
		}
		entry := &scratch.parsed[i]
		entry.patchIdx = i
		entry.overflowSegs = nil
		entry.segCount = 0
		segs, usedInline, err := splitPatchPathZeroAlloc(p.Path, &entry.inlineSegs)
		if err != nil {
			return err
		}
		if len(segs) == 0 {
			return errors.New("collections: template-v1 patch path cannot be empty")
		}
		if segs[0] == "_id" {
			return errors.New("collections: template-v1 patch cannot mutate _id")
		}
		for _, seg := range segs {
			if err := validateTemplateV1FieldName(seg); err != nil {
				return err
			}
		}
		if usedInline {
			entry.segCount = len(segs)
		} else {
			entry.overflowSegs = segs
		}
	}

	// Insertion sort parsed entries by segment path (0 allocs, O(n) on already-sorted
	// and tiny constant factor for typical small patch lists).
	for i := 1; i < len(scratch.parsed); i++ {
		cur := scratch.parsed[i]
		curSegs := cur.rawSegs()
		j := i - 1
		for j >= 0 && comparePathSegments(scratch.parsed[j].rawSegs(), curSegs) > 0 {
			scratch.parsed[j+1] = scratch.parsed[j]
			j--
		}
		scratch.parsed[j+1] = cur
	}

	// Bind stable segs slice after sorting completes.
	for i := range scratch.parsed {
		e := &scratch.parsed[i]
		e.segs = e.rawSegs()
	}

	// Reject duplicate or conflicting prefix paths (a vs a.b).
	for i := 1; i < len(scratch.parsed); i++ {
		prev := scratch.parsed[i-1].segs
		cur := scratch.parsed[i].segs
		if pathSegmentsEqual(prev, cur) {
			return fmt.Errorf("collections: duplicate template-v1 patch path %q", patches[scratch.parsed[i].patchIdx].Path)
		}
		if pathSegmentsPrefix(prev, cur) {
			return fmt.Errorf("collections: conflicting template-v1 patch paths %q and %q",
				patches[scratch.parsed[i-1].patchIdx].Path,
				patches[scratch.parsed[i].patchIdx].Path)
		}
	}
	return nil
}

func validateTemplateV1PatchOpValue(p *TemplateV1FieldPatch) error {
	switch p.Op {
	case TemplateV1PatchSet:
		switch p.Value.Kind {
		case TemplateV1PatchValueNull, TemplateV1PatchValueBool, TemplateV1PatchValueInt64, TemplateV1PatchValueUint64, TemplateV1PatchValueString, TemplateV1PatchValueBytes:
			return nil
		case TemplateV1PatchValueFloat32Vector:
			if len(p.Value.Float32Vector) == 0 {
				return errors.New("collections: template-v1 patch float32_vector cannot be empty")
			}
			for _, elem := range p.Value.Float32Vector {
				f := float64(elem)
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return errors.New("collections: template-v1 patch float32_vector cannot contain NaN or Inf")
				}
			}
			return nil
		case TemplateV1PatchValueFloat64:
			if math.IsNaN(p.Value.Float64) || math.IsInf(p.Value.Float64, 0) {
				return errors.New("collections: template-v1 patch float64 cannot be NaN or Inf")
			}
			return nil
		case TemplateV1PatchValueJSONNumber:
			if p.Value.Str == "" || !isValidTemplateV1JSONNumber(p.Value.Str) {
				return fmt.Errorf("collections: invalid template-v1 patch JSON number %q", p.Value.Str)
			}
			return nil
		case TemplateV1PatchValueRawJSON:
			if len(bytes.TrimSpace(p.Value.RawJSON)) == 0 || !json.Valid(p.Value.RawJSON) {
				return errors.New("collections: invalid template-v1 patch raw JSON")
			}
			return nil
		default:
			return fmt.Errorf("collections: unsupported template-v1 patch value kind %d", p.Value.Kind)
		}
	case TemplateV1PatchInc, TemplateV1PatchMul:
		switch p.Value.Kind {
		case TemplateV1PatchValueInt64:
			return nil
		case TemplateV1PatchValueFloat64:
			if math.IsNaN(p.Value.Float64) || math.IsInf(p.Value.Float64, 0) {
				return errors.New("collections: template-v1 numeric patch float64 cannot be NaN or Inf")
			}
			return nil
		default:
			return errors.New("collections: template-v1 numeric patch requires an int64 or float64 operand")
		}
	case TemplateV1PatchMin, TemplateV1PatchMax:
		switch p.Value.Kind {
		case TemplateV1PatchValueNull, TemplateV1PatchValueBool, TemplateV1PatchValueInt64, TemplateV1PatchValueUint64, TemplateV1PatchValueString:
			return nil
		case TemplateV1PatchValueFloat64:
			if math.IsNaN(p.Value.Float64) || math.IsInf(p.Value.Float64, 0) {
				return errors.New("collections: template-v1 $min/$max float64 cannot be NaN or Inf")
			}
			return nil
		case TemplateV1PatchValueJSONNumber:
			if p.Value.Str == "" || !isValidTemplateV1JSONNumber(p.Value.Str) {
				return fmt.Errorf("collections: invalid template-v1 $min/$max JSON number %q", p.Value.Str)
			}
			return nil
		default:
			return errors.New("collections: template-v1 $min/$max requires a comparable scalar operand")
		}
	case TemplateV1PatchCurrentDate:
		switch p.Value.Kind {
		case TemplateV1PatchValueString, TemplateV1PatchValueInt64:
			return nil
		default:
			return errors.New("collections: template-v1 $currentDate requires string or int64 timestamp value")
		}
	case TemplateV1PatchUnset:
		return nil
	default:
		return fmt.Errorf("collections: unsupported template-v1 patch op %d", p.Op)
	}
}

func splitPatchPathZeroAlloc(rawPath string, inline *[8]string) ([]string, bool, error) {
	if rawPath == "" {
		return nil, false, errors.New("collections: template-v1 patch path cannot be empty")
	}
	if strings.IndexByte(rawPath, '\\') >= 0 {
		segs, err := projSplitEscapedFieldPath(rawPath)
		return segs, false, err
	}
	// Fast path: no escapes.
	if strings.IndexByte(rawPath, '.') < 0 {
		inline[0] = rawPath
		return inline[:1], true, nil
	}
	count := 0
	start := 0
	for i := 0; i < len(rawPath); i++ {
		if rawPath[i] == '.' {
			if i == start {
				return nil, false, fmt.Errorf("collections: empty path segment in %q", rawPath)
			}
			if count < len(inline) {
				inline[count] = rawPath[start:i]
			}
			count++
			start = i + 1
		}
	}
	if start == len(rawPath) {
		return nil, false, fmt.Errorf("collections: trailing dot in path %q", rawPath)
	}
	if count < len(inline) {
		inline[count] = rawPath[start:]
		return inline[:count+1], true, nil
	}
	// Deeper than 8 segments: fall back to slice allocation.
	return strings.Split(rawPath, "."), false, nil
}

func comparePathSegments(a, b []string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	if len(a) < len(b) {
		return -1
	}
	if len(a) > len(b) {
		return 1
	}
	return 0
}

func pathSegmentsEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func pathSegmentsPrefix(prefix, full []string) bool {
	if len(prefix) >= len(full) {
		return false
	}
	for i := range prefix {
		if prefix[i] != full[i] {
			return false
		}
	}
	return true
}

func binarySearchField(fields []string, target string) int {
	lo, hi := 0, len(fields)-1
	for lo <= hi {
		mid := int(uint(lo+hi) >> 1)
		f := fields[mid]
		if f == target {
			return mid
		}
		if f < target {
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return -1
}

// parseInt64Bytes parses a base-10 signed integer directly from ASCII bytes
// with zero allocations.
func parseInt64Bytes(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if i == len(b) {
			return 0, false
		}
	}
	var acc uint64
	const maxPos = uint64(math.MaxInt64)
	const maxNeg = uint64(math.MaxInt64) + 1
	limit := maxPos
	if neg {
		limit = maxNeg
	}
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if acc > (limit-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if neg {
		if acc == maxNeg {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func parseFloat64Bytes(b []byte) (float64, error) {
	// Zero-alloc unsafe string view is safe because strconv.ParseFloat does not retain s.
	s := unsafe.String(unsafe.SliceData(b), len(b))
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, err
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, errors.New("collections: template-v1 numeric overflow")
	}
	return v, nil
}

// appendEncodedScalarPatchValue appends a scalar TemplateV1PatchValue to dst
// with zero heap allocations. Returns needsGeneral=true if the value is a
// RawJSON object or array that may contain nested templates.
func appendEncodedScalarPatchValue(dst []byte, v TemplateV1PatchValue, numBuf *[32]byte) ([]byte, bool, error) {
	switch v.Kind {
	case TemplateV1PatchValueNull:
		return append(dst, templateV1KindNull), false, nil
	case TemplateV1PatchValueBool:
		if v.Bool {
			return append(dst, templateV1KindTrue), false, nil
		}
		return append(dst, templateV1KindFalse), false, nil
	case TemplateV1PatchValueInt64:
		var buf [9]byte
		buf[0] = templateV1KindInt64
		binary.LittleEndian.PutUint64(buf[1:], uint64(v.Int64))
		return append(dst, buf[:]...), false, nil
	case TemplateV1PatchValueUint64:
		var buf [9]byte
		buf[0] = templateV1KindUint64
		binary.LittleEndian.PutUint64(buf[1:], v.Uint64)
		return append(dst, buf[:]...), false, nil
	case TemplateV1PatchValueFloat64:
		dst = append(dst, templateV1KindFloat64)
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], math.Float64bits(v.Float64))
		return append(dst, buf[:]...), false, nil
	case TemplateV1PatchValueJSONNumber:
		dst = append(dst, templateV1KindJSONNumber)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v.Str)))
		return append(dst, v.Str...), false, nil
	case TemplateV1PatchValueString:
		dst = append(dst, templateV1KindString)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v.Str)))
		return append(dst, v.Str...), false, nil
	case TemplateV1PatchValueBytes:
		dst = append(dst, templateV1KindBytes)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v.Bytes)))
		return append(dst, v.Bytes...), false, nil
	case TemplateV1PatchValueFloat32Vector:
		dst = append(dst, templateV1KindArray)
		dst = appendTemplateV1Uvarint(dst, uint64(len(v.Float32Vector)))
		var buf [9]byte
		buf[0] = templateV1KindFloat64
		for _, elem := range v.Float32Vector {
			binary.BigEndian.PutUint64(buf[1:], math.Float64bits(float64(elem)))
			dst = append(dst, buf[:]...)
		}
		return dst, false, nil
	case TemplateV1PatchValueRawJSON:
		trimmed := bytes.TrimSpace(v.RawJSON)
		if len(trimmed) == 0 {
			return dst, false, errors.New("collections: invalid template-v1 patch raw JSON")
		}
		switch trimmed[0] {
		case '{', '[':
			return dst, true, nil
		case 'n':
			if bytes.Equal(trimmed, []byte("null")) {
				return append(dst, templateV1KindNull), false, nil
			}
		case 't':
			if bytes.Equal(trimmed, []byte("true")) {
				return append(dst, templateV1KindTrue), false, nil
			}
		case 'f':
			if bytes.Equal(trimmed, []byte("false")) {
				return append(dst, templateV1KindFalse), false, nil
			}
		case '"':
			// Fast path for unescaped JSON string scalar.
			if bytes.IndexByte(trimmed[1:len(trimmed)-1], '\\') < 0 {
				inner := trimmed[1 : len(trimmed)-1]
				dst = append(dst, templateV1KindString)
				dst = appendTemplateV1Uvarint(dst, uint64(len(inner)))
				return append(dst, inner...), false, nil
			}
			return dst, true, nil
		default:
			// JSON number scalar.
			if isValidTemplateV1JSONNumber(trimmed) {
				dst = append(dst, templateV1KindJSONNumber)
				dst = appendTemplateV1Uvarint(dst, uint64(len(trimmed)))
				return append(dst, trimmed...), false, nil
			}
		}
		return dst, true, nil
	default:
		return dst, false, fmt.Errorf("collections: unsupported template-v1 patch value kind %d", v.Kind)
	}
}

func exactInt64EqualsFloat64(i int64, f float64) bool {
	if math.IsNaN(f) || f < -9223372036854775808.0 || f >= 9223372036854775808.0 {
		return false
	}
	if math.Trunc(f) != f {
		return false
	}
	return int64(f) == i
}

func exactUint64EqualsFloat64(u uint64, f float64) bool {
	if math.IsNaN(f) || f < 0 || f >= 18446744073709551616.0 {
		return false
	}
	if math.Trunc(f) != f {
		return false
	}
	return uint64(f) == u
}

func isIntegerJSONNumberBytes(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	for _, c := range b {
		if c == '.' || c == 'e' || c == 'E' {
			return false
		}
	}
	return true
}

func slotNumericEqual(slotRaw []byte, v TemplateV1PatchValue) bool {
	if len(slotRaw) == 0 {
		return false
	}
	switch slotRaw[0] {
	case templateV1KindInt64:
		if len(slotRaw) != 9 {
			return false
		}
		curI := int64(binary.LittleEndian.Uint64(slotRaw[1:9]))
		switch v.Kind {
		case TemplateV1PatchValueInt64:
			return curI == v.Int64
		case TemplateV1PatchValueUint64:
			return curI >= 0 && uint64(curI) == v.Uint64
		case TemplateV1PatchValueFloat64:
			return exactInt64EqualsFloat64(curI, v.Float64)
		case TemplateV1PatchValueJSONNumber:
			trimmed := bytes.TrimSpace(unsafe.Slice(unsafe.StringData(v.Str), len(v.Str)))
			if vI, ok := parseInt64Bytes(trimmed); ok {
				return curI == vI
			}
			if isIntegerJSONNumberBytes(trimmed) {
				return false
			}
			vI, ok := exactJSONNumberInt64(trimmed)
			return ok && curI == vI
		}
	case templateV1KindUint64:
		if len(slotRaw) != 9 {
			return false
		}
		curU := binary.LittleEndian.Uint64(slotRaw[1:9])
		switch v.Kind {
		case TemplateV1PatchValueUint64:
			return curU == v.Uint64
		case TemplateV1PatchValueInt64:
			return v.Int64 >= 0 && curU == uint64(v.Int64)
		case TemplateV1PatchValueFloat64:
			return exactUint64EqualsFloat64(curU, v.Float64)
		case TemplateV1PatchValueJSONNumber:
			trimmed := bytes.TrimSpace(unsafe.Slice(unsafe.StringData(v.Str), len(v.Str)))
			if vU, err := strconv.ParseUint(string(trimmed), 10, 64); err == nil {
				return curU == vU
			}
			if isIntegerJSONNumberBytes(trimmed) {
				return false
			}
			vU, ok := exactJSONNumberUint64(trimmed)
			return ok && curU == vU
		}
	case templateV1KindJSONNumber:
		pos := 1
		n, err := readTemplateV1Uvarint(slotRaw, &pos)
		if err != nil || pos+int(n) != len(slotRaw) {
			return false
		}
		numBytes := slotRaw[pos : pos+int(n)]
		switch v.Kind {
		case TemplateV1PatchValueInt64:
			if curI, ok := parseInt64Bytes(numBytes); ok {
				return curI == v.Int64
			}
			if isIntegerJSONNumberBytes(numBytes) {
				return false
			}
			curI, ok := exactJSONNumberInt64(numBytes)
			return ok && curI == v.Int64
		case TemplateV1PatchValueUint64:
			if curU, err := strconv.ParseUint(string(numBytes), 10, 64); err == nil {
				return curU == v.Uint64
			}
			if isIntegerJSONNumberBytes(numBytes) {
				return false
			}
			curU, ok := exactJSONNumberUint64(numBytes)
			return ok && curU == v.Uint64
		case TemplateV1PatchValueFloat64:
			if curI, ok := parseInt64Bytes(numBytes); ok {
				return exactInt64EqualsFloat64(curI, v.Float64)
			}
			if isIntegerJSONNumberBytes(numBytes) {
				return false
			}
			f, err := parseFloat64Bytes(numBytes)
			if err != nil {
				return false
			}
			return math.Float64bits(f) == math.Float64bits(v.Float64)
		}
	case templateV1KindFloat64:
		if len(slotRaw) != 9 {
			return false
		}
		curF := math.Float64frombits(binary.BigEndian.Uint64(slotRaw[1:9]))
		switch v.Kind {
		case TemplateV1PatchValueInt64:
			return exactInt64EqualsFloat64(v.Int64, curF)
		case TemplateV1PatchValueUint64:
			return exactUint64EqualsFloat64(v.Uint64, curF)
		case TemplateV1PatchValueJSONNumber:
			trimmed := bytes.TrimSpace(unsafe.Slice(unsafe.StringData(v.Str), len(v.Str)))
			if vI, ok := parseInt64Bytes(trimmed); ok {
				return exactInt64EqualsFloat64(vI, curF)
			}
			if isIntegerJSONNumberBytes(trimmed) {
				return false
			}
			f, err := parseFloat64Bytes(trimmed)
			if err != nil {
				return false
			}
			return math.Float64bits(curF) == math.Float64bits(f)
		}
	}
	return false
}

// appendIncSlotValue applies $inc(delta) to an existing encoded slot value.
// Returns (dst, changed, err). Zero allocations on hot path.
func appendIncSlotValue(dst []byte, existing []byte, delta TemplateV1PatchValue, numBuf *[32]byte) ([]byte, bool, error) {
	if len(existing) == 0 {
		return dst, false, errors.New("collections: malformed template-v1 slot value")
	}
	switch existing[0] {
	case templateV1KindInt64:
		if len(existing) != 9 {
			return dst, false, errors.New("collections: malformed template-v1 int64")
		}
		cur := int64(binary.LittleEndian.Uint64(existing[1:9]))
		if delta.Kind == TemplateV1PatchValueInt64 {
			d := delta.Int64
			if d == 0 {
				return dst, false, nil
			}
			if (d > 0 && cur > math.MaxInt64-d) || (d < 0 && cur < math.MinInt64-d) {
				return dst, false, errors.New("collections: template-v1 $inc int64 overflow")
			}
			var buf [9]byte
			buf[0] = templateV1KindInt64
			binary.LittleEndian.PutUint64(buf[1:], uint64(cur+d))
			return append(dst, buf[:]...), true, nil
		}
		if delta.Float64 == 0 {
			return dst, false, nil
		}
		nextF := float64(cur) + delta.Float64
		if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
			return dst, false, errors.New("collections: template-v1 $inc float64 overflow")
		}
		var buf [9]byte
		buf[0] = templateV1KindFloat64
		binary.BigEndian.PutUint64(buf[1:], math.Float64bits(nextF))
		return append(dst, buf[:]...), true, nil
	case templateV1KindUint64:
		if len(existing) != 9 {
			return dst, false, errors.New("collections: malformed template-v1 uint64")
		}
		cur := binary.LittleEndian.Uint64(existing[1:9])
		if delta.Kind == TemplateV1PatchValueInt64 {
			d := delta.Int64
			if d == 0 {
				return dst, false, nil
			}
			var next uint64
			if d > 0 {
				ud := uint64(d)
				if cur > math.MaxUint64-ud {
					return dst, false, errors.New("collections: template-v1 $inc uint64 overflow")
				}
				next = cur + ud
			} else {
				mag := uint64(-(d + 1)) + 1
				if cur < mag {
					return dst, false, errors.New("collections: template-v1 $inc uint64 underflow")
				}
				next = cur - mag
			}
			var buf [9]byte
			buf[0] = templateV1KindUint64
			binary.LittleEndian.PutUint64(buf[1:], next)
			return append(dst, buf[:]...), true, nil
		}
		if delta.Float64 == 0 {
			return dst, false, nil
		}
		nextF := float64(cur) + delta.Float64
		if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
			return dst, false, errors.New("collections: template-v1 $inc float64 overflow")
		}
		var buf [9]byte
		buf[0] = templateV1KindFloat64
		binary.BigEndian.PutUint64(buf[1:], math.Float64bits(nextF))
		return append(dst, buf[:]...), true, nil
	case templateV1KindJSONNumber:
		pos := 1
		n, err := readTemplateV1Uvarint(existing, &pos)
		if err != nil || n > uint64(len(existing)-pos) || pos+int(n) != len(existing) {
			return dst, false, errors.New("collections: malformed template-v1 JSON number")
		}
		numBytes := existing[pos : pos+int(n)]
		if delta.Kind == TemplateV1PatchValueInt64 {
			if cur, ok := parseInt64Bytes(numBytes); ok {
				d := delta.Int64
				if d == 0 {
					return dst, false, nil
				}
				if (d > 0 && cur > math.MaxInt64-d) || (d < 0 && cur < math.MinInt64-d) {
					return dst, false, errors.New("collections: template-v1 $inc int64 overflow")
				}
				next := cur + d
				nb := strconv.AppendInt(numBuf[:0], next, 10)
				dst = append(dst, templateV1KindJSONNumber)
				dst = appendTemplateV1Uvarint(dst, uint64(len(nb)))
				return append(dst, nb...), true, nil
			}
			if curU, ok := parseASCIIUint64(numBytes); ok {
				d := delta.Int64
				if d == 0 {
					return dst, false, nil
				}
				var nextU uint64
				if d > 0 {
					ud := uint64(d)
					if curU > math.MaxUint64-ud {
						return dst, false, errors.New("collections: template-v1  uint64 overflow")
					}
					nextU = curU + ud
				} else {
					mag := uint64(-(d + 1)) + 1
					if curU < mag {
						return dst, false, errors.New("collections: template-v1  uint64 underflow")
					}
					nextU = curU - mag
				}
				nb := strconv.AppendUint(numBuf[:0], nextU, 10)
				dst = append(dst, templateV1KindJSONNumber)
				dst = appendTemplateV1Uvarint(dst, uint64(len(nb)))
				return append(dst, nb...), true, nil
			}
			// Existing JSON number is not an exact int64/uint64 (e.g. fractional); validate then check zero delta.
			curF, err := parseFloat64Bytes(numBytes)
			if err != nil {
				return dst, false, err
			}
			if delta.Int64 == 0 {
				return dst, false, nil
			}
			nextF := curF + float64(delta.Int64)
			if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
				return dst, false, errors.New("collections: template-v1 $inc float64 overflow")
			}
			dst = append(dst, templateV1KindFloat64)
			var buf [8]byte
			binary.BigEndian.PutUint64(buf[:], math.Float64bits(nextF))
			return append(dst, buf[:]...), true, nil
		}
		// delta is Float64
		if delta.Float64 == 0 {
			if _, ok := parseInt64Bytes(numBytes); !ok {
				if _, err := parseFloat64Bytes(numBytes); err != nil {
					return dst, false, err
				}
			}
			return dst, false, nil
		}
		curF, err := parseFloat64Bytes(numBytes)
		if err != nil {
			return dst, false, err
		}
		nextF := curF + delta.Float64
		if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
			return dst, false, errors.New("collections: template-v1 $inc float64 overflow")
		}
		dst = append(dst, templateV1KindFloat64)
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], math.Float64bits(nextF))
		return append(dst, buf[:]...), true, nil

	case templateV1KindFloat64:
		if len(existing) != 9 {
			return dst, false, errors.New("collections: malformed template-v1 float64")
		}
		curBits := binary.BigEndian.Uint64(existing[1:9])
		curF := math.Float64frombits(curBits)
		var nextF float64
		if delta.Kind == TemplateV1PatchValueInt64 {
			if delta.Int64 == 0 {
				return dst, false, nil
			}
			nextF = curF + float64(delta.Int64)
		} else {
			if delta.Float64 == 0 {
				return dst, false, nil
			}
			nextF = curF + delta.Float64
		}
		if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
			return dst, false, errors.New("collections: template-v1 $inc float64 overflow")
		}
		nextBits := math.Float64bits(nextF)
		if nextBits == curBits {
			return dst, false, nil
		}
		dst = append(dst, templateV1KindFloat64)
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], nextBits)
		return append(dst, buf[:]...), true, nil

	default:
		return dst, false, ErrTemplateV1PatchNonNumeric
	}
}

func checkedMulInt64Patch(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	if (a == math.MinInt64 && b == -1) || (b == math.MinInt64 && a == -1) {
		return 0, false
	}
	prod := a * b
	if prod/b != a {
		return 0, false
	}
	return prod, true
}

// appendMulSlotValue applies $mul(factor) to an existing encoded slot value.
func appendMulSlotValue(dst []byte, existing []byte, factor TemplateV1PatchValue, numBuf *[32]byte) ([]byte, bool, error) {
	if len(existing) == 0 {
		return dst, false, errors.New("collections: malformed template-v1 slot value")
	}
	switch existing[0] {
	case templateV1KindInt64:
		if len(existing) != 9 {
			return dst, false, errors.New("collections: malformed template-v1 int64")
		}
		cur := int64(binary.LittleEndian.Uint64(existing[1:9]))
		if factor.Kind == TemplateV1PatchValueInt64 {
			next, ok := checkedMulInt64Patch(cur, factor.Int64)
			if !ok {
				return dst, false, errors.New("collections: template-v1 $mul int64 overflow")
			}
			if next == cur {
				return dst, false, nil
			}
			var buf [9]byte
			buf[0] = templateV1KindInt64
			binary.LittleEndian.PutUint64(buf[1:], uint64(next))
			return append(dst, buf[:]...), true, nil
		}
		if factor.Float64 == 1 {
			return dst, false, nil
		}
		nextF := float64(cur) * factor.Float64
		if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
			return dst, false, errors.New("collections: template-v1 $mul float64 overflow")
		}
		if exactInt64EqualsFloat64(cur, nextF) {
			return dst, false, nil
		}
		var buf [9]byte
		buf[0] = templateV1KindFloat64
		binary.BigEndian.PutUint64(buf[1:], math.Float64bits(nextF))
		return append(dst, buf[:]...), true, nil
	case templateV1KindUint64:
		if len(existing) != 9 {
			return dst, false, errors.New("collections: malformed template-v1 uint64")
		}
		cur := binary.LittleEndian.Uint64(existing[1:9])
		if factor.Kind == TemplateV1PatchValueInt64 {
			if factor.Int64 < 0 {
				return dst, false, errors.New("collections: template-v1 $mul uint64 negative factor")
			}
			uf := uint64(factor.Int64)
			if cur > 0 && uf > 0 && cur > math.MaxUint64/uf {
				return dst, false, errors.New("collections: template-v1 $mul uint64 overflow")
			}
			next := cur * uf
			if next == cur {
				return dst, false, nil
			}
			var buf [9]byte
			buf[0] = templateV1KindUint64
			binary.LittleEndian.PutUint64(buf[1:], next)
			return append(dst, buf[:]...), true, nil
		}
		if factor.Float64 == 1 {
			return dst, false, nil
		}
		nextF := float64(cur) * factor.Float64
		if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
			return dst, false, errors.New("collections: template-v1 $mul float64 overflow")
		}
		if exactUint64EqualsFloat64(cur, nextF) {
			return dst, false, nil
		}
		var buf [9]byte
		buf[0] = templateV1KindFloat64
		binary.BigEndian.PutUint64(buf[1:], math.Float64bits(nextF))
		return append(dst, buf[:]...), true, nil
	case templateV1KindJSONNumber:
		pos := 1
		n, err := readTemplateV1Uvarint(existing, &pos)
		if err != nil || n > uint64(len(existing)-pos) || pos+int(n) != len(existing) {
			return dst, false, errors.New("collections: malformed template-v1 JSON number")
		}
		numBytes := existing[pos : pos+int(n)]
		if factor.Kind == TemplateV1PatchValueInt64 {
			if cur, ok := parseInt64Bytes(numBytes); ok {
				next, ok := checkedMulInt64Patch(cur, factor.Int64)
				if !ok {
					return dst, false, errors.New("collections: template-v1 $mul int64 overflow")
				}
				if next == cur {
					return dst, false, nil
				}
				nb := strconv.AppendInt(numBuf[:0], next, 10)
				dst = append(dst, templateV1KindJSONNumber)
				dst = appendTemplateV1Uvarint(dst, uint64(len(nb)))
				return append(dst, nb...), true, nil
			}
			curF, err := parseFloat64Bytes(numBytes)
			if err != nil {
				return dst, false, err
			}
			nextF := curF * float64(factor.Int64)
			if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
				return dst, false, errors.New("collections: template-v1 $mul float64 overflow")
			}
			if nextF == curF {
				return dst, false, nil
			}
			dst = append(dst, templateV1KindFloat64)
			var buf [8]byte
			binary.BigEndian.PutUint64(buf[:], math.Float64bits(nextF))
			return append(dst, buf[:]...), true, nil
		}
		curF, err := parseFloat64Bytes(numBytes)
		if err != nil {
			return dst, false, err
		}
		nextF := curF * factor.Float64
		if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
			return dst, false, errors.New("collections: template-v1 $mul float64 overflow")
		}
		if nextF == curF {
			return dst, false, nil
		}
		dst = append(dst, templateV1KindFloat64)
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], math.Float64bits(nextF))
		return append(dst, buf[:]...), true, nil
	case templateV1KindFloat64:
		if len(existing) != 9 {
			return dst, false, errors.New("collections: malformed template-v1 float64")
		}
		curBits := binary.BigEndian.Uint64(existing[1:9])
		curF := math.Float64frombits(curBits)
		var nextF float64
		if factor.Kind == TemplateV1PatchValueInt64 {
			nextF = curF * float64(factor.Int64)
		} else {
			nextF = curF * factor.Float64
		}
		if math.IsNaN(nextF) || math.IsInf(nextF, 0) {
			return dst, false, errors.New("collections: template-v1 $mul float64 overflow")
		}
		nextBits := math.Float64bits(nextF)
		if nextBits == curBits {
			return dst, false, nil
		}
		dst = append(dst, templateV1KindFloat64)
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], nextBits)
		return append(dst, buf[:]...), true, nil
	default:
		return dst, false, ErrTemplateV1PatchNonNumeric
	}
}

func templateV1SlotScalarRank(existing []byte) (int, error) {
	if len(existing) == 0 {
		return 0, errors.New("collections: malformed template-v1 slot value")
	}
	switch existing[0] {
	case templateV1KindNull:
		return 1, nil
	case templateV1KindJSONNumber, templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
		return 2, nil
	case templateV1KindString:
		return 3, nil
	case templateV1KindFalse, templateV1KindTrue:
		return 4, nil
	default:
		return 0, errors.New("collections: template-v1 $min/$max unsupported existing field type")
	}
}

func templateV1PatchValueRank(v TemplateV1PatchValue) (int, error) {
	switch v.Kind {
	case TemplateV1PatchValueNull:
		return 1, nil
	case TemplateV1PatchValueInt64, TemplateV1PatchValueUint64, TemplateV1PatchValueFloat64, TemplateV1PatchValueJSONNumber:
		return 2, nil
	case TemplateV1PatchValueString:
		return 3, nil
	case TemplateV1PatchValueBool:
		return 4, nil
	default:
		return 0, errors.New("collections: template-v1 $min/$max unsupported operand type")
	}
}

func compareTemplateV1SlotWithPatchValue(existing []byte, target TemplateV1PatchValue) (int, error) {
	er, err := templateV1SlotScalarRank(existing)
	if err != nil {
		return 0, err
	}
	tr, err := templateV1PatchValueRank(target)
	if err != nil {
		return 0, err
	}
	if er != tr {
		if er < tr {
			return -1, nil
		}
		return 1, nil
	}
	switch er {
	case 1:
		return 0, nil
	case 2:
		var ef float64
		var ei int64
		var eu uint64
		var eIsInt, eIsUint bool
		switch existing[0] {
		case templateV1KindInt64:
			if len(existing) != 9 {
				return 0, errors.New("collections: malformed template-v1 int64")
			}
			ei = int64(binary.LittleEndian.Uint64(existing[1:9]))
			eIsInt = true
			ef = float64(ei)
		case templateV1KindUint64:
			if len(existing) != 9 {
				return 0, errors.New("collections: malformed template-v1 uint64")
			}
			eu = binary.LittleEndian.Uint64(existing[1:9])
			eIsUint = true
			ef = float64(eu)
		case templateV1KindJSONNumber:
			pos := 1
			n, err := readTemplateV1Uvarint(existing, &pos)
			if err != nil || n > uint64(len(existing)-pos) || pos+int(n) != len(existing) {
				return 0, errors.New("collections: malformed template-v1 JSON number")
			}
			nb := existing[pos : pos+int(n)]
			if v, ok := parseInt64Bytes(nb); ok {
				ei, eIsInt = v, true
				ef = float64(v)
			} else if u, uErr := strconv.ParseUint(string(nb), 10, 64); uErr == nil {
				eu, eIsUint = u, true
				ef = float64(u)
			} else {
				ef, err = parseFloat64Bytes(nb)
				if err != nil {
					return 0, err
				}
			}
		default:
			if len(existing) != 9 {
				return 0, errors.New("collections: malformed template-v1 float64")
			}
			ef = math.Float64frombits(binary.BigEndian.Uint64(existing[1:9]))
		}
		var tf float64
		var ti int64
		var tu uint64
		var tIsInt, tIsUint bool
		switch target.Kind {
		case TemplateV1PatchValueInt64:
			ti, tIsInt = target.Int64, true
			tf = float64(target.Int64)
		case TemplateV1PatchValueUint64:
			tu, tIsUint = target.Uint64, true
			tf = float64(target.Uint64)
		case TemplateV1PatchValueFloat64:
			tf = target.Float64
		case TemplateV1PatchValueJSONNumber:
			if v, ok := parseInt64Bytes([]byte(target.Str)); ok {
				ti, tIsInt = v, true
				tf = float64(v)
			} else if u, uErr := strconv.ParseUint(target.Str, 10, 64); uErr == nil {
				tu, tIsUint = u, true
				tf = float64(u)
			} else {
				tf, err = parseFloat64Bytes([]byte(target.Str))
				if err != nil {
					return 0, err
				}
			}
		}
		if eIsInt && tIsInt {
			if ei < ti {
				return -1, nil
			}
			if ei > ti {
				return 1, nil
			}
			return 0, nil
		}
		if eIsUint && tIsUint {
			if eu < tu {
				return -1, nil
			}
			if eu > tu {
				return 1, nil
			}
			return 0, nil
		}
		if eIsUint && tIsInt {
			if ti < 0 {
				return 1, nil
			}
			u := uint64(ti)
			if eu < u {
				return -1, nil
			}
			if eu > u {
				return 1, nil
			}
			return 0, nil
		}
		if eIsInt && tIsUint {
			if ei < 0 {
				return -1, nil
			}
			u := uint64(ei)
			if u < tu {
				return -1, nil
			}
			if u > tu {
				return 1, nil
			}
			return 0, nil
		}
		if eIsInt {
			return compareFieldInt64Float64(ei, tf), nil
		}
		if tIsInt {
			return -compareFieldInt64Float64(ti, ef), nil
		}
		if eIsUint {
			return compareFieldUint64Float64(eu, tf), nil
		}
		if tIsUint {
			return -compareFieldUint64Float64(tu, ef), nil
		}
		if math.IsNaN(ef) {
			if math.IsNaN(tf) {
				return 0, nil
			}
			return -1, nil
		}
		if math.IsNaN(tf) {
			return 1, nil
		}
		if ef < tf {
			return -1, nil
		}
		if ef > tf {
			return 1, nil
		}
		return 0, nil
	case 3:
		pos := 1
		n, err := readTemplateV1Uvarint(existing, &pos)
		if err != nil || n > uint64(len(existing)-pos) || pos+int(n) != len(existing) {
			return 0, errors.New("collections: malformed template-v1 string")
		}
		es := string(existing[pos : pos+int(n)])
		if es < target.Str {
			return -1, nil
		}
		if es > target.Str {
			return 1, nil
		}
		return 0, nil
	case 4:
		eb := existing[0] == templateV1KindTrue
		if eb == target.Bool {
			return 0, nil
		}
		if !eb && target.Bool {
			return -1, nil
		}
		return 1, nil
	default:
		return 0, errors.New("collections: template-v1 $min/$max unsupported comparison")
	}
}

func compareFieldUint64Float64(u uint64, f float64) int {
	if math.IsNaN(f) {
		return 1
	}
	const maxUint64Plus1 = 18446744073709551616.0 // 2^64, exact in float64
	if f < 0 {
		return 1
	}
	if f >= maxUint64Plus1 {
		return -1
	}
	trunc := uint64(f)
	if u < trunc {
		return -1
	}
	if u > trunc {
		return 1
	}
	if f > float64(trunc) {
		return -1
	}
	return 0
}

// appendMinMaxSlotValue applies $min (isMax=false) or $max (isMax=true) to an existing slot.
func appendMinMaxSlotValue(dst []byte, existing []byte, target TemplateV1PatchValue, isMax bool, numBuf *[32]byte) ([]byte, bool, error) {
	cmp, err := compareTemplateV1SlotWithPatchValue(existing, target)
	if err != nil {
		return dst, false, err
	}
	replace := (!isMax && cmp > 0) || (isMax && cmp < 0)
	if !replace {
		return dst, false, nil
	}
	out, _, err := appendEncodedScalarPatchValue(dst, target, numBuf)
	if err != nil {
		return dst, false, err
	}
	return out, true, nil
}

// PatchTemplateV1StoredDocumentInto applies patches to a stored TD1D document
// without decoding untouched fields.
//
// On slotted TD1D documents when all mutations target existing slots without
// changing template schemas, it splices unchanged byte spans into dst[:0]
// (never mutating borrowed current) and recomputes the offset table in-place
// with 0 B/op, 0 allocs/op into pre-sized scratch.
//
// When all target slots produce identical effective values (or $unset targets
// missing fields), it returns (current, false, stats{UnchangedNoOp: 1}, nil)
// with 0 B/op, 0 allocs/op.
//
// On schema changes or legacy unslotted TD1D documents, it walks existing
// fields as raw encoded value slices (zero JSON round-trip), checks
// resolver.lookupTemplateV1ByHash for template reuse (TemplateReusedWithoutJSON),
// or emits a canonical TD1I+TD1H envelope (NewTemplatePrepared).
func PatchTemplateV1StoredDocumentInto(
	dst, current []byte,
	patches []TemplateV1FieldPatch,
	resolver templateV1Resolver,
	scratch *TemplateV1PatchScratch,
) (out []byte, changed bool, stats TemplateV1PatchStats, err error) {
	if resolver == nil {
		return nil, false, TemplateV1PatchStats{}, errTemplateV1MissingResolver
	}
	if scratch == nil {
		scratch = &TemplateV1PatchScratch{}
	}
	scratch.reset()

	if err := validateAndParseTemplateV1Patches(patches, scratch); err != nil {
		return nil, false, TemplateV1PatchStats{}, err
	}

	root, err := parseTemplateV1StoredDocument(current)
	if err != nil {
		return nil, false, TemplateV1PatchStats{}, err
	}
	if len(patches) == 0 {
		return current, false, TemplateV1PatchStats{UnchangedNoOp: 1}, nil
	}

	// Fast path: slotted TD1D root (same-template splice and existing-template
	// top-level scalar field additions).
	if root.slotted {
		out, changed, templateReused, needsSchemaChange, err := patchSlottedRootFastPath(dst, current, root, patches, resolver, scratch)
		if err != nil {
			return nil, false, TemplateV1PatchStats{}, err
		}
		if !needsSchemaChange {
			if !changed {
				return current, false, TemplateV1PatchStats{UnchangedNoOp: 1}, nil
			}
			if templateReused {
				return out, true, TemplateV1PatchStats{TemplateReusedWithoutJSON: 1}, nil
			}
			return out, true, TemplateV1PatchStats{FastPathSpliced: 1}, nil
		}
	}

	// Schema-change & legacy unslotted TD1D fallback (zero JSON round-trip).
	return patchTemplateV1General(dst, current, root, patches, resolver, scratch)
}

func computeMergedTemplateV1Hash(oldFields []string, additions []templateV1SlotAddition, buf *[]byte) [32]byte {
	raw := (*buf)[:0]
	raw = append(raw, templateV1RecordMagic...)
	raw = appendTemplateV1Uvarint(raw, uint64(len(oldFields)+len(additions)))
	oi := 0
	ai := 0
	for oi < len(oldFields) || ai < len(additions) {
		var field string
		if ai >= len(additions) || (oi < len(oldFields) && oldFields[oi] < additions[ai].field) {
			field = oldFields[oi]
			oi++
		} else {
			field = additions[ai].field
			ai++
		}
		raw = appendTemplateV1Uvarint(raw, uint64(len(field)))
		raw = append(raw, field...)
	}
	*buf = raw
	return sha256.Sum256(raw)
}

func patchSlottedRootFastPath(
	dst, current []byte,
	root templateV1ObjectRef,
	patches []TemplateV1FieldPatch,
	resolver templateV1Resolver,
	scratch *TemplateV1PatchScratch,
) (out []byte, changed bool, templateReused bool, needsSchemaChange bool, err error) {
	tpl, err := resolver.lookupTemplateV1(root.templateID)
	if err != nil {
		return nil, false, false, false, err
	}
	fieldCount := len(tpl.fields)
	if fieldCount < 1 {
		return nil, false, false, true, nil
	}
	table, fieldValues, err := td1sSplitSlottedBody(root.values, root.wide, fieldCount)
	if err != nil {
		return nil, false, false, false, err
	}

	parsed := scratch.parsed
	i := 0
	for i < len(parsed) {
		topField := parsed[i].segs[0]
		// Group all patches sharing the same top-level field (already sorted).
		j := i + 1
		for j < len(parsed) && parsed[j].segs[0] == topField {
			j++
		}
		slotIdx := binarySearchField(tpl.fields, topField)
		if slotIdx < 0 {
			// Field does not exist in root template.
			allUnset := true
			for k := i; k < j; k++ {
				if patches[parsed[k].patchIdx].Op != TemplateV1PatchUnset {
					allUnset = false
					break
				}
			}
			if allUnset {
				i = j
				continue
			}
			// Direct top-level scalar field addition: accumulate in scratch.additions
			// so existing-template transitions emit slotted TD1D directly without
			// falling back to patchTemplateV1General.
			if len(parsed[i].segs) == 1 {
				p := &patches[parsed[i].patchIdx]
				encStart := len(scratch.encBuf)
				var needsGeneral bool
				if p.Op == TemplateV1PatchMul {
					zeroVal := TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: 0}
					if p.Value.Kind == TemplateV1PatchValueFloat64 {
						zeroVal = TemplateV1PatchValue{Kind: TemplateV1PatchValueFloat64, Float64: 0}
					}
					scratch.encBuf, needsGeneral, err = appendEncodedScalarPatchValue(scratch.encBuf, zeroVal, &scratch.numBuf)
				} else {
					scratch.encBuf, needsGeneral, err = appendEncodedScalarPatchValue(scratch.encBuf, p.Value, &scratch.numBuf)
				}
				if err != nil {
					return nil, false, false, false, err
				}
				if needsGeneral {
					return nil, false, false, true, nil
				}
				scratch.additions = append(scratch.additions, templateV1SlotAddition{
					field:    topField,
					encStart: encStart,
					encEnd:   len(scratch.encBuf),
				})
				i = j
				continue
			}
			// Nested addition under missing top-level field -> schema-change path.
			return nil, false, false, true, nil
		}

		start, end, err := td1sSlotRange(table, fieldValues, root.wide, fieldCount, slotIdx)
		if err != nil {
			return nil, false, false, false, err
		}
		slotRaw := fieldValues[start:end]

		if len(parsed[i].segs) == 1 {
			// Direct top-level field mutation (guaranteed j == i+1 due to conflict check).
			p := &patches[parsed[i].patchIdx]
			switch p.Op {
			case TemplateV1PatchUnset:
				// Removing an existing field -> schema-change path.
				return nil, false, false, true, nil
			case TemplateV1PatchSet, TemplateV1PatchCurrentDate:
				encStart := len(scratch.encBuf)
				var needsGeneral bool
				scratch.encBuf, needsGeneral, err = appendEncodedScalarPatchValue(scratch.encBuf, p.Value, &scratch.numBuf)
				if err != nil {
					return nil, false, false, false, err
				}
				if needsGeneral {
					return nil, false, false, true, nil
				}
				newSlot := scratch.encBuf[encStart:]
				if bytes.Equal(slotRaw, newSlot) || slotNumericEqual(slotRaw, p.Value) {
					scratch.encBuf = scratch.encBuf[:encStart]
				} else {
					scratch.replacements = append(scratch.replacements, templateV1SlotReplacement{
						slotIdx:  slotIdx,
						oldStart: start,
						oldEnd:   end,
						encStart: encStart,
						encEnd:   len(scratch.encBuf),
					})
				}
			case TemplateV1PatchInc:
				encStart := len(scratch.encBuf)
				var slotChanged bool
				scratch.encBuf, slotChanged, err = appendIncSlotValue(scratch.encBuf, slotRaw, p.Value, &scratch.numBuf)
				if err != nil {
					return nil, false, false, false, err
				}
				if slotChanged {
					scratch.replacements = append(scratch.replacements, templateV1SlotReplacement{
						slotIdx:  slotIdx,
						oldStart: start,
						oldEnd:   end,
						encStart: encStart,
						encEnd:   len(scratch.encBuf),
					})
				}
			case TemplateV1PatchMul:
				encStart := len(scratch.encBuf)
				var slotChanged bool
				scratch.encBuf, slotChanged, err = appendMulSlotValue(scratch.encBuf, slotRaw, p.Value, &scratch.numBuf)
				if err != nil {
					return nil, false, false, false, err
				}
				if slotChanged {
					scratch.replacements = append(scratch.replacements, templateV1SlotReplacement{
						slotIdx:  slotIdx,
						oldStart: start,
						oldEnd:   end,
						encStart: encStart,
						encEnd:   len(scratch.encBuf),
					})
				}
			case TemplateV1PatchMin, TemplateV1PatchMax:
				encStart := len(scratch.encBuf)
				var slotChanged bool
				scratch.encBuf, slotChanged, err = appendMinMaxSlotValue(scratch.encBuf, slotRaw, p.Value, p.Op == TemplateV1PatchMax, &scratch.numBuf)
				if err != nil {
					return nil, false, false, false, err
				}
				if slotChanged {
					scratch.replacements = append(scratch.replacements, templateV1SlotReplacement{
						slotIdx:  slotIdx,
						oldStart: start,
						oldEnd:   end,
						encStart: encStart,
						encEnd:   len(scratch.encBuf),
					})
				}
			}
		} else {
			// Nested patch(es) under existing top-level slot.
			if len(slotRaw) == 0 {
				return nil, false, false, false, errors.New("collections: malformed template-v1 slot value")
			}
			switch slotRaw[0] {
			case templateV1KindSlottedObject:
				pos := 1
				nestedObj, err := td1sReadStoredSlottedObject(slotRaw, &pos)
				if err != nil {
					return nil, false, false, false, err
				}
				if pos != len(slotRaw) {
					return nil, false, false, false, errors.New("collections: trailing nested slotted object bytes")
				}
				encStart := len(scratch.encBuf)
				var nestedChanged, nestedSchemaChange bool
				scratch.encBuf, nestedChanged, nestedSchemaChange, err = patchSlottedNestedFastPath(
					scratch.encBuf, nestedObj, parsed[i:j], 1, patches, resolver, scratch,
				)
				if err != nil {
					return nil, false, false, false, err
				}
				if nestedSchemaChange {
					return nil, false, false, true, nil
				}
				if nestedChanged {
					scratch.replacements = append(scratch.replacements, templateV1SlotReplacement{
						slotIdx:  slotIdx,
						oldStart: start,
						oldEnd:   end,
						encStart: encStart,
						encEnd:   len(scratch.encBuf),
					})
				} else {
					scratch.encBuf = scratch.encBuf[:encStart]
				}
			case templateV1KindObject:
				// Unslotted nested object -> schema-change / general path.
				return nil, false, false, true, nil
			default:
				// Non-object parent: fail closed on $set/$inc, no-op on $unset.
				for k := i; k < j; k++ {
					if patches[parsed[k].patchIdx].Op != TemplateV1PatchUnset {
						return nil, false, false, false, ErrTemplateV1PatchInvalidParent
					}
				}
			}
		}
		i = j
	}

	if len(scratch.replacements) == 0 && len(scratch.additions) == 0 {
		return current, false, false, false, nil
	}

	if len(scratch.additions) > 0 {
		dstHash := computeMergedTemplateV1Hash(tpl.fields, scratch.additions, &scratch.tplRawBuf)
		dstTpl, err := resolver.lookupTemplateV1ByHash(dstHash)
		if err != nil {
			if isMissingTemplateV1Lookup(err) {
				// Brand-new template: fall back to patchTemplateV1General so
				// TD1T + TD1I + TD1H creation stays atomic and fail-closed.
				return nil, false, false, true, nil
			}
			return nil, false, false, false, err
		}
		newFieldCount := fieldCount + len(scratch.additions)
		if len(dstTpl.fields) != newFieldCount {
			return nil, false, false, true, nil
		}

		newValuesLen := len(fieldValues)
		for _, r := range scratch.replacements {
			newValuesLen += (r.encEnd - r.encStart) - (r.oldEnd - r.oldStart)
		}
		for _, a := range scratch.additions {
			newValuesLen += a.encEnd - a.encStart
		}
		if cap(scratch.offsets) < newFieldCount-1 {
			scratch.offsets = make([]int, newFieldCount-1)
		} else {
			scratch.offsets = scratch.offsets[:newFieldCount-1]
		}

		pos := 0
		outSlot := 0
		oldSlot := 0
		replIdx := 0
		addIdx := 0
		for oldSlot < fieldCount || addIdx < len(scratch.additions) {
			if outSlot > 0 {
				scratch.offsets[outSlot-1] = pos
			}
			if addIdx >= len(scratch.additions) || (oldSlot < fieldCount && tpl.fields[oldSlot] < scratch.additions[addIdx].field) {
				if replIdx < len(scratch.replacements) && scratch.replacements[replIdx].slotIdx == oldSlot {
					r := scratch.replacements[replIdx]
					pos += r.encEnd - r.encStart
					replIdx++
				} else {
					start, end, rangeErr := td1sSlotRange(table, fieldValues, root.wide, fieldCount, oldSlot)
					if rangeErr != nil {
						return nil, false, false, false, rangeErr
					}
					pos += end - start
				}
				oldSlot++
			} else {
				a := scratch.additions[addIdx]
				pos += a.encEnd - a.encStart
				addIdx++
			}
			outSlot++
		}

		meta, wide, tableLen := td1sMeta(newFieldCount, newValuesLen)
		needed := len(templateV1StoredMagic) + 1 + binary.MaxVarintLen64*2 + tableLen + newValuesLen
		out = dst[:0]
		if cap(out) < needed {
			out = make([]byte, 0, needed)
		}
		out = append(out, templateV1StoredMagic...)
		out = append(out, td1sSlottedRootSentinel)
		out = appendTemplateV1Uvarint(out, dstTpl.id)
		out = appendTemplateV1Uvarint(out, meta)
		if !wide {
			var buf [2]byte
			for k := 0; k < newFieldCount-1; k++ {
				binary.LittleEndian.PutUint16(buf[:], uint16(scratch.offsets[k]))
				out = append(out, buf[:]...)
			}
		} else {
			var buf [4]byte
			for k := 0; k < newFieldCount-1; k++ {
				binary.LittleEndian.PutUint32(buf[:], uint32(scratch.offsets[k]))
				out = append(out, buf[:]...)
			}
		}

		oldSlot = 0
		replIdx = 0
		addIdx = 0
		spanStart := -1
		spanEnd := -1
		for oldSlot < fieldCount || addIdx < len(scratch.additions) {
			if addIdx >= len(scratch.additions) || (oldSlot < fieldCount && tpl.fields[oldSlot] < scratch.additions[addIdx].field) {
				if replIdx < len(scratch.replacements) && scratch.replacements[replIdx].slotIdx == oldSlot {
					if spanStart >= 0 {
						out = append(out, fieldValues[spanStart:spanEnd]...)
						spanStart = -1
					}
					r := scratch.replacements[replIdx]
					out = append(out, scratch.encBuf[r.encStart:r.encEnd]...)
					replIdx++
				} else {
					start, end, rangeErr := td1sSlotRange(table, fieldValues, root.wide, fieldCount, oldSlot)
					if rangeErr != nil {
						return nil, false, false, false, rangeErr
					}
					if spanStart < 0 {
						spanStart = start
					}
					spanEnd = end
				}
				oldSlot++
			} else {
				if spanStart >= 0 {
					out = append(out, fieldValues[spanStart:spanEnd]...)
					spanStart = -1
				}
				a := scratch.additions[addIdx]
				out = append(out, scratch.encBuf[a.encStart:a.encEnd]...)
				addIdx++
			}
		}
		if spanStart >= 0 {
			out = append(out, fieldValues[spanStart:spanEnd]...)
		}
		return out, true, true, false, nil
	}

	// Splice replacements into dst[:0] without mutating current.
	newValuesLen := len(fieldValues)
	for _, r := range scratch.replacements {
		newValuesLen += (r.encEnd - r.encStart) - (r.oldEnd - r.oldStart)
	}
	if cap(scratch.offsets) < fieldCount-1 {
		scratch.offsets = make([]int, fieldCount-1)
	} else {
		scratch.offsets = scratch.offsets[:fieldCount-1]
	}

	// Recompute (fieldCount-1) offsets in O(fieldCount) without decoding untouched slots.
	delta := 0
	replIdx := 0
	for s := 0; s < fieldCount; s++ {
		if s > 0 {
			scratch.offsets[s-1] = td1sReadOffset(table, root.wide, s-1) + delta
		}
		if replIdx < len(scratch.replacements) && scratch.replacements[replIdx].slotIdx == s {
			r := scratch.replacements[replIdx]
			delta += (r.encEnd - r.encStart) - (r.oldEnd - r.oldStart)
			replIdx++
		}
	}

	meta, wide, tableLen := td1sMeta(fieldCount, newValuesLen)
	needed := len(templateV1StoredMagic) + 1 + binary.MaxVarintLen64*2 + tableLen + newValuesLen
	out = dst[:0]
	if cap(out) < needed {
		out = make([]byte, 0, needed)
	}
	out = append(out, templateV1StoredMagic...)
	out = append(out, td1sSlottedRootSentinel)
	out = appendTemplateV1Uvarint(out, root.templateID)
	out = appendTemplateV1Uvarint(out, meta)
	if !wide {
		var buf [2]byte
		for k := 0; k < fieldCount-1; k++ {
			binary.LittleEndian.PutUint16(buf[:], uint16(scratch.offsets[k]))
			out = append(out, buf[:]...)
		}
	} else {
		var buf [4]byte
		for k := 0; k < fieldCount-1; k++ {
			binary.LittleEndian.PutUint32(buf[:], uint32(scratch.offsets[k]))
			out = append(out, buf[:]...)
		}
	}

	// Copy unchanged contiguous byte spans interleaved with replacement slots.
	cursor := 0
	for _, r := range scratch.replacements {
		if r.oldStart > cursor {
			out = append(out, fieldValues[cursor:r.oldStart]...)
		}
		out = append(out, scratch.encBuf[r.encStart:r.encEnd]...)
		cursor = r.oldEnd
	}
	if cursor < len(fieldValues) {
		out = append(out, fieldValues[cursor:]...)
	}
	return out, true, false, false, nil
}

// patchSlottedNestedFastPath splices a nested templateV1KindSlottedObject in-place
// if all patches target existing direct fields (depth+1 == len(segs)) without
// schema changes. Deeper nesting (>2 levels) delegates to the general binary path.
func patchSlottedNestedFastPath(
	dst []byte,
	obj templateV1ObjectRef,
	group []templateV1ParsedPatch,
	depth int,
	patches []TemplateV1FieldPatch,
	resolver templateV1Resolver,
	scratch *TemplateV1PatchScratch,
) ([]byte, bool, bool, error) {
	tpl, err := resolver.lookupTemplateV1(obj.templateID)
	if err != nil {
		return dst, false, false, err
	}
	fieldCount := len(tpl.fields)
	if fieldCount < 1 {
		return dst, false, true, nil
	}
	table, fieldValues, err := td1sSplitSlottedBody(obj.values, obj.wide, fieldCount)
	if err != nil {
		return dst, false, false, err
	}

	scratch.nestedRepls = scratch.nestedRepls[:0]
	scratch.nestedEncBuf = scratch.nestedEncBuf[:0]

	for i := 0; i < len(group); i++ {
		if len(group[i].segs) != depth+1 {
			// 3+ level nesting: delegate to general binary tree builder (zero JSON).
			return dst, false, true, nil
		}
		field := group[i].segs[depth]
		p := &patches[group[i].patchIdx]
		slotIdx := binarySearchField(tpl.fields, field)
		if slotIdx < 0 {
			if p.Op == TemplateV1PatchUnset {
				continue
			}
			return dst, false, true, nil
		}
		start, end, err := td1sSlotRange(table, fieldValues, obj.wide, fieldCount, slotIdx)
		if err != nil {
			return dst, false, false, err
		}
		slotRaw := fieldValues[start:end]
		switch p.Op {
		case TemplateV1PatchUnset:
			return dst, false, true, nil
		case TemplateV1PatchSet, TemplateV1PatchCurrentDate:
			encStart := len(scratch.nestedEncBuf)
			var needsGeneral bool
			scratch.nestedEncBuf, needsGeneral, err = appendEncodedScalarPatchValue(scratch.nestedEncBuf, p.Value, &scratch.numBuf)
			if err != nil {
				return dst, false, false, err
			}
			if needsGeneral {
				return dst, false, true, nil
			}
			if bytes.Equal(slotRaw, scratch.nestedEncBuf[encStart:]) || slotNumericEqual(slotRaw, p.Value) {
				scratch.nestedEncBuf = scratch.nestedEncBuf[:encStart]
			} else {
				scratch.nestedRepls = append(scratch.nestedRepls, templateV1SlotReplacement{
					slotIdx:  slotIdx,
					oldStart: start,
					oldEnd:   end,
					encStart: encStart,
					encEnd:   len(scratch.nestedEncBuf),
				})
			}
		case TemplateV1PatchInc:
			encStart := len(scratch.nestedEncBuf)
			var slotChanged bool
			scratch.nestedEncBuf, slotChanged, err = appendIncSlotValue(scratch.nestedEncBuf, slotRaw, p.Value, &scratch.numBuf)
			if err != nil {
				return dst, false, false, err
			}
			if slotChanged {
				scratch.nestedRepls = append(scratch.nestedRepls, templateV1SlotReplacement{
					slotIdx:  slotIdx,
					oldStart: start,
					oldEnd:   end,
					encStart: encStart,
					encEnd:   len(scratch.nestedEncBuf),
				})
			}
		case TemplateV1PatchMul:
			encStart := len(scratch.nestedEncBuf)
			var slotChanged bool
			scratch.nestedEncBuf, slotChanged, err = appendMulSlotValue(scratch.nestedEncBuf, slotRaw, p.Value, &scratch.numBuf)
			if err != nil {
				return dst, false, false, err
			}
			if slotChanged {
				scratch.nestedRepls = append(scratch.nestedRepls, templateV1SlotReplacement{
					slotIdx:  slotIdx,
					oldStart: start,
					oldEnd:   end,
					encStart: encStart,
					encEnd:   len(scratch.nestedEncBuf),
				})
			}
		case TemplateV1PatchMin, TemplateV1PatchMax:
			encStart := len(scratch.nestedEncBuf)
			var slotChanged bool
			scratch.nestedEncBuf, slotChanged, err = appendMinMaxSlotValue(scratch.nestedEncBuf, slotRaw, p.Value, p.Op == TemplateV1PatchMax, &scratch.numBuf)
			if err != nil {
				return dst, false, false, err
			}
			if slotChanged {
				scratch.nestedRepls = append(scratch.nestedRepls, templateV1SlotReplacement{
					slotIdx:  slotIdx,
					oldStart: start,
					oldEnd:   end,
					encStart: encStart,
					encEnd:   len(scratch.nestedEncBuf),
				})
			}
		}
	}

	if len(scratch.nestedRepls) == 0 {
		return dst, false, false, nil
	}

	newValuesLen := len(fieldValues)
	for _, r := range scratch.nestedRepls {
		newValuesLen += (r.encEnd - r.encStart) - (r.oldEnd - r.oldStart)
	}
	if cap(scratch.nestedOffsets) < fieldCount-1 {
		scratch.nestedOffsets = make([]int, fieldCount-1)
	} else {
		scratch.nestedOffsets = scratch.nestedOffsets[:fieldCount-1]
	}
	delta := 0
	replIdx := 0
	for s := 0; s < fieldCount; s++ {
		if s > 0 {
			scratch.nestedOffsets[s-1] = td1sReadOffset(table, obj.wide, s-1) + delta
		}
		if replIdx < len(scratch.nestedRepls) && scratch.nestedRepls[replIdx].slotIdx == s {
			r := scratch.nestedRepls[replIdx]
			delta += (r.encEnd - r.encStart) - (r.oldEnd - r.oldStart)
			replIdx++
		}
	}

	meta, wide, _ := td1sMeta(fieldCount, newValuesLen)
	dst = append(dst, templateV1KindSlottedObject)
	dst = appendTemplateV1Uvarint(dst, obj.templateID)
	dst = appendTemplateV1Uvarint(dst, meta)
	if !wide {
		var buf [2]byte
		for k := 0; k < fieldCount-1; k++ {
			binary.LittleEndian.PutUint16(buf[:], uint16(scratch.nestedOffsets[k]))
			dst = append(dst, buf[:]...)
		}
	} else {
		var buf [4]byte
		for k := 0; k < fieldCount-1; k++ {
			binary.LittleEndian.PutUint32(buf[:], uint32(scratch.nestedOffsets[k]))
			dst = append(dst, buf[:]...)
		}
	}
	cursor := 0
	for _, r := range scratch.nestedRepls {
		if r.oldStart > cursor {
			dst = append(dst, fieldValues[cursor:r.oldStart]...)
		}
		dst = append(dst, scratch.nestedEncBuf[r.encStart:r.encEnd]...)
		cursor = r.oldEnd
	}
	if cursor < len(fieldValues) {
		dst = append(dst, fieldValues[cursor:]...)
	}
	return dst, true, false, nil
}

// --- General binary schema-change & legacy unslotted TD1D path (ZERO JSON round-trip) ---

type patchedTemplateObject struct {
	fields    []string
	values    []patchedTemplateFieldValue
	record    templateV1Record
	persisted *templateV1Template // non-nil if hash already exists in resolver
	changed   bool
}

type patchedTemplateFieldValue struct {
	// Exactly one of storedRaw, hashRaw, or childObj is active.
	storedRaw []byte // raw stored TD1D value slice (numeric template IDs for nested objects)
	hashRaw   []byte // raw TD1H value slice (hash-encoded nested objects from RawJSON)
	childObj  *patchedTemplateObject
}

type patchGeneralBuilder struct {
	resolver         templateV1Resolver
	patches          []TemplateV1FieldPatch
	newRecordsByHash map[[32]byte]templateV1Record
	needsNewTemplate bool
	numBuf           [32]byte
}

func (b *patchGeneralBuilder) recordNewTemplate(rec templateV1Record) {
	b.needsNewTemplate = true
	if b.newRecordsByHash == nil {
		b.newRecordsByHash = make(map[[32]byte]templateV1Record)
	}
	b.newRecordsByHash[rec.hash] = rec
}

func (b *patchGeneralBuilder) lookupOrRecord(fields []string) (templateV1Record, *templateV1Template, error) {
	rec, err := buildTemplateV1Record(fields)
	if err != nil {
		return templateV1Record{}, nil, err
	}
	tpl, err := b.resolver.lookupTemplateV1ByHash(rec.hash)
	if err == nil {
		return rec, tpl, nil
	}
	if !isMissingTemplateV1Lookup(err) {
		return templateV1Record{}, nil, err
	}
	b.recordNewTemplate(rec)
	return rec, nil, nil
}

func extractExistingObjectSlots(obj templateV1ObjectRef, resolver templateV1Resolver) ([]string, [][]byte, error) {
	tpl, err := resolver.lookupTemplateV1(obj.templateID)
	if err != nil {
		return nil, nil, err
	}
	fieldCount := len(tpl.fields)
	slots := make([][]byte, fieldCount)
	if obj.slotted {
		table, fieldValues, err := td1sSplitSlottedBody(obj.values, obj.wide, fieldCount)
		if err != nil {
			return nil, nil, err
		}
		for i := 0; i < fieldCount; i++ {
			start, end, err := td1sSlotRange(table, fieldValues, obj.wide, fieldCount, i)
			if err != nil {
				return nil, nil, err
			}
			slots[i] = fieldValues[start:end]
		}
		return tpl.fields, slots, nil
	}
	pos := 0
	for i := 0; i < fieldCount; i++ {
		start := pos
		if err := skipTemplateV1Value(obj.values, &pos, resolver); err != nil {
			return nil, nil, err
		}
		slots[i] = obj.values[start:pos]
	}
	if pos != len(obj.values) {
		return nil, nil, errors.New("collections: trailing template-v1 object values")
	}
	return tpl.fields, slots, nil
}

func (b *patchGeneralBuilder) encodeRawJSONValue(raw []byte) (patchedTemplateFieldValue, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return patchedTemplateFieldValue{}, fmt.Errorf("collections: invalid template-v1 patch raw JSON: %w", err)
	}
	var state templateV1BuildState
	hashVal, err := state.appendValue(nil, val)
	if err != nil {
		return patchedTemplateFieldValue{}, err
	}
	// Check if any templates introduced by RawJSON are missing from resolver.
	hasNew := false
	checkRec := func(rec templateV1Record) error {
		_, err := b.resolver.lookupTemplateV1ByHash(rec.hash)
		if err == nil {
			return nil
		}
		if !isMissingTemplateV1Lookup(err) {
			return err
		}
		b.recordNewTemplate(rec)
		hasNew = true
		return nil
	}
	if state.hasRecord {
		if err := checkRec(state.firstRecord); err != nil {
			return patchedTemplateFieldValue{}, err
		}
	}
	for _, rec := range state.records {
		if err := checkRec(rec); err != nil {
			return patchedTemplateFieldValue{}, err
		}
	}
	if !hasNew {
		// Convert hash-encoded value directly to stored value using persisted IDs!
		pos := 0
		storedVal, _, err := appendTemplateV1ConvertedValue(nil, hashVal, &pos, b.resolver, nil, nil, false)
		if err != nil {
			return patchedTemplateFieldValue{}, err
		}
		return patchedTemplateFieldValue{storedRaw: storedVal}, nil
	}
	return patchedTemplateFieldValue{hashRaw: hashVal}, nil
}

func (b *patchGeneralBuilder) encodeLeafSetOrInc(p *TemplateV1FieldPatch, existing []byte, exists bool) (patchedTemplateFieldValue, bool, error) {
	switch p.Op {
	case TemplateV1PatchInc:
		if exists {
			out, changed, err := appendIncSlotValue(nil, existing, p.Value, &b.numBuf)
			if err != nil {
				return patchedTemplateFieldValue{}, false, err
			}
			if !changed {
				return patchedTemplateFieldValue{storedRaw: existing}, false, nil
			}
			return patchedTemplateFieldValue{storedRaw: out}, true, nil
		}
		// $inc on missing field treats missing as 0 -> creates field with delta value.
		out, _, err := appendEncodedScalarPatchValue(nil, p.Value, &b.numBuf)
		if err != nil {
			return patchedTemplateFieldValue{}, false, err
		}
		return patchedTemplateFieldValue{storedRaw: out}, true, nil
	case TemplateV1PatchMul:
		if exists {
			out, changed, err := appendMulSlotValue(nil, existing, p.Value, &b.numBuf)
			if err != nil {
				return patchedTemplateFieldValue{}, false, err
			}
			if !changed {
				return patchedTemplateFieldValue{storedRaw: existing}, false, nil
			}
			return patchedTemplateFieldValue{storedRaw: out}, true, nil
		}
		// $mul on missing field sets field to 0 of the operand's numeric type.
		zeroVal := TemplateV1PatchValue{Kind: TemplateV1PatchValueInt64, Int64: 0}
		if p.Value.Kind == TemplateV1PatchValueFloat64 {
			zeroVal = TemplateV1PatchValue{Kind: TemplateV1PatchValueFloat64, Float64: 0}
		}
		out, _, err := appendEncodedScalarPatchValue(nil, zeroVal, &b.numBuf)
		if err != nil {
			return patchedTemplateFieldValue{}, false, err
		}
		return patchedTemplateFieldValue{storedRaw: out}, true, nil
	case TemplateV1PatchMin, TemplateV1PatchMax:
		if exists {
			out, changed, err := appendMinMaxSlotValue(nil, existing, p.Value, p.Op == TemplateV1PatchMax, &b.numBuf)
			if err != nil {
				return patchedTemplateFieldValue{}, false, err
			}
			if !changed {
				return patchedTemplateFieldValue{storedRaw: existing}, false, nil
			}
			return patchedTemplateFieldValue{storedRaw: out}, true, nil
		}
		out, _, err := appendEncodedScalarPatchValue(nil, p.Value, &b.numBuf)
		if err != nil {
			return patchedTemplateFieldValue{}, false, err
		}
		return patchedTemplateFieldValue{storedRaw: out}, true, nil
	}
	// $set / $currentDate
	out, needsGeneral, err := appendEncodedScalarPatchValue(nil, p.Value, &b.numBuf)
	if err != nil {
		return patchedTemplateFieldValue{}, false, err
	}
	if needsGeneral {
		val, err := b.encodeRawJSONValue(p.Value.RawJSON)
		if err != nil {
			return patchedTemplateFieldValue{}, false, err
		}
		if exists && val.storedRaw != nil && bytes.Equal(existing, val.storedRaw) {
			return patchedTemplateFieldValue{storedRaw: existing}, false, nil
		}
		return val, true, nil
	}
	if exists && (bytes.Equal(existing, out) || slotNumericEqual(existing, p.Value)) {
		return patchedTemplateFieldValue{storedRaw: existing}, false, nil
	}
	return patchedTemplateFieldValue{storedRaw: out}, true, nil
}

func (b *patchGeneralBuilder) buildPatchedObject(
	existingObj *templateV1ObjectRef,
	group []templateV1ParsedPatch,
	depth int,
) (*patchedTemplateObject, error) {
	var oldFields []string
	var oldSlots [][]byte
	if existingObj != nil {
		var err error
		oldFields, oldSlots, err = extractExistingObjectSlots(*existingObj, b.resolver)
		if err != nil {
			return nil, err
		}
	}

	newFields := make([]string, 0, len(oldFields)+len(group))
	newValues := make([]patchedTemplateFieldValue, 0, len(oldFields)+len(group))
	changed := existingObj == nil

	oi := 0
	gi := 0
	for oi < len(oldFields) || gi < len(group) {
		// Identify next patch group sharing the same field at `depth`.
		var patchField string
		gj := gi
		if gi < len(group) {
			patchField = group[gi].segs[depth]
			gj = gi + 1
			for gj < len(group) && group[gj].segs[depth] == patchField {
				gj++
			}
		}

		cmp := 0
		if oi >= len(oldFields) {
			cmp = 1 // take patch
		} else if gi >= len(group) {
			cmp = -1 // take old
		} else if oldFields[oi] < patchField {
			cmp = -1
		} else if oldFields[oi] > patchField {
			cmp = 1
		}

		if cmp < 0 {
			// Untouched existing field: keep raw slice directly!
			newFields = append(newFields, oldFields[oi])
			newValues = append(newValues, patchedTemplateFieldValue{storedRaw: oldSlots[oi]})
			oi++
			continue
		}

		if cmp == 0 {
			// Patch(es) target an existing field.
			existingSlot := oldSlots[oi]
			if len(group[gi].segs) == depth+1 {
				p := &b.patches[group[gi].patchIdx]
				if p.Op == TemplateV1PatchUnset {
					// Omit field.
					changed = true
				} else {
					val, fieldChanged, err := b.encodeLeafSetOrInc(p, existingSlot, true)
					if err != nil {
						return nil, err
					}
					if fieldChanged {
						changed = true
					}
					newFields = append(newFields, oldFields[oi])
					newValues = append(newValues, val)
				}
			} else {
				// Nested patches under existing field.
				if len(existingSlot) == 0 {
					return nil, errors.New("collections: malformed template-v1 slot value")
				}
				switch existingSlot[0] {
				case templateV1KindObject, templateV1KindSlottedObject:
					childRef, err := templateV1ObjectValue(existingSlot)
					if err != nil {
						return nil, err
					}
					childObj, err := b.buildPatchedObject(&childRef, group[gi:gj], depth+1)
					if err != nil {
						return nil, err
					}
					if childObj.changed {
						changed = true
						newFields = append(newFields, oldFields[oi])
						newValues = append(newValues, patchedTemplateFieldValue{childObj: childObj})
					} else {
						newFields = append(newFields, oldFields[oi])
						newValues = append(newValues, patchedTemplateFieldValue{storedRaw: existingSlot})
					}
				default:
					for k := gi; k < gj; k++ {
						if b.patches[group[k].patchIdx].Op != TemplateV1PatchUnset {
							return nil, ErrTemplateV1PatchInvalidParent
						}
					}
					// All nested ops are $unset on non-object -> keep unchanged.
					newFields = append(newFields, oldFields[oi])
					newValues = append(newValues, patchedTemplateFieldValue{storedRaw: existingSlot})
				}
			}
			oi++
			gi = gj
			continue
		}

		// cmp > 0: patch(es) target a missing field.
		if len(group[gi].segs) == depth+1 {
			p := &b.patches[group[gi].patchIdx]
			if p.Op != TemplateV1PatchUnset {
				val, _, err := b.encodeLeafSetOrInc(p, nil, false)
				if err != nil {
					return nil, err
				}
				changed = true
				newFields = append(newFields, patchField)
				newValues = append(newValues, val)
			}
		} else {
			// Nested patches under a missing parent: skip if all are $unset,
			// otherwise create intermediate object.
			allUnset := true
			for k := gi; k < gj; k++ {
				if b.patches[group[k].patchIdx].Op != TemplateV1PatchUnset {
					allUnset = false
					break
				}
			}
			if !allUnset {
				childObj, err := b.buildPatchedObject(nil, group[gi:gj], depth+1)
				if err != nil {
					return nil, err
				}
				changed = true
				newFields = append(newFields, patchField)
				newValues = append(newValues, patchedTemplateFieldValue{childObj: childObj})
			}
		}
		gi = gj
	}

	obj := &patchedTemplateObject{
		fields:  newFields,
		values:  newValues,
		changed: changed,
	}
	if changed {
		rec, tpl, err := b.lookupOrRecord(newFields)
		if err != nil {
			return nil, err
		}
		obj.record = rec
		obj.persisted = tpl
	}
	return obj, nil
}

func emitStoredPatchedObject(dst []byte, obj *patchedTemplateObject, isRoot bool, forceSlottedRoot bool) ([]byte, error) {
	if obj.persisted == nil {
		return nil, errors.New("collections: missing persisted template ID for stored object")
	}
	fieldCount := len(obj.fields)
	slotted := fieldCount >= td1sSlottedMinFields || (isRoot && forceSlottedRoot && fieldCount >= 1)
	var valBuf []byte
	var offsets []int
	if slotted {
		offsets = make([]int, fieldCount-1)
	}
	for i := range obj.values {
		if slotted && i > 0 {
			offsets[i-1] = len(valBuf)
		}
		v := &obj.values[i]
		if v.childObj != nil {
			var err error
			valBuf, err = emitStoredPatchedObject(valBuf, v.childObj, false, false)
			if err != nil {
				return nil, err
			}
		} else if v.storedRaw != nil {
			valBuf = append(valBuf, v.storedRaw...)
		} else {
			return nil, errors.New("collections: unexpected hash value in stored object emit")
		}
	}

	if isRoot {
		dst = append(dst, templateV1StoredMagic...)
		if slotted {
			dst = append(dst, td1sSlottedRootSentinel)
			dst = appendTemplateV1Uvarint(dst, obj.persisted.id)
			dst = td1sAppendSlottedPayload(dst, fieldCount, offsets, valBuf)
		} else {
			dst = appendTemplateV1Uvarint(dst, obj.persisted.id)
			dst = append(dst, valBuf...)
		}
		return dst, nil
	}

	if slotted {
		dst = append(dst, templateV1KindSlottedObject)
		dst = appendTemplateV1Uvarint(dst, obj.persisted.id)
		dst = td1sAppendSlottedPayload(dst, fieldCount, offsets, valBuf)
	} else {
		dst = append(dst, templateV1KindObject)
		dst = appendTemplateV1Uvarint(dst, obj.persisted.id)
		dst = append(dst, valBuf...)
	}
	return dst, nil
}

// appendStoredValueAsHashValue converts a stored TD1D value slice (where nested
// objects use numeric template IDs) into a TD1H value slice (where nested
// objects use 32-byte template hashes). Scalars are copied byte-for-byte.
func appendStoredValueAsHashValue(dst []byte, raw []byte, pos *int, resolver templateV1Resolver) ([]byte, error) {
	if *pos >= len(raw) {
		return nil, errors.New("collections: malformed template-v1 stored value")
	}
	start := *pos
	kind := raw[start]
	switch kind {
	case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
		*pos++
		return append(dst, kind), nil
	case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
		if len(raw)-start < 9 {
			return nil, errors.New("collections: malformed template-v1 number")
		}
		*pos += 9
		return append(dst, raw[start:*pos]...), nil
	case templateV1KindString, templateV1KindJSONNumber, templateV1KindBytes:
		*pos++
		n, err := readTemplateV1Uvarint(raw, pos)
		if err != nil || n > uint64(len(raw)-*pos) {
			return nil, errors.New("collections: malformed template-v1 string/number")
		}
		*pos += int(n)
		return append(dst, raw[start:*pos]...), nil
	case templateV1KindArray:
		*pos++
		count, err := readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return nil, err
		}
		if err := validateTemplateV1ArrayCount(raw, pos, count); err != nil {
			return nil, err
		}
		dst = append(dst, templateV1KindArray)
		dst = appendTemplateV1Uvarint(dst, count)
		for i := uint64(0); i < count; i++ {
			dst, err = appendStoredValueAsHashValue(dst, raw, pos, resolver)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	case templateV1KindObject:
		*pos++
		id, err := readTemplateV1TemplateID(raw, pos)
		if err != nil {
			return nil, err
		}
		tpl, err := resolver.lookupTemplateV1(id)
		if err != nil {
			return nil, err
		}
		dst = append(dst, templateV1KindObject)
		dst = append(dst, tpl.hash[:]...)
		for range tpl.fields {
			dst, err = appendStoredValueAsHashValue(dst, raw, pos, resolver)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	case templateV1KindSlottedObject:
		*pos++
		objRef, err := td1sReadStoredSlottedObject(raw, pos)
		if err != nil {
			return nil, err
		}
		tpl, err := resolver.lookupTemplateV1(objRef.templateID)
		if err != nil {
			return nil, err
		}
		table, fieldValues, err := td1sSplitSlottedBody(objRef.values, objRef.wide, len(tpl.fields))
		if err != nil {
			return nil, err
		}
		dst = append(dst, templateV1KindObject)
		dst = append(dst, tpl.hash[:]...)
		for i := range tpl.fields {
			s, e, err := td1sSlotRange(table, fieldValues, objRef.wide, len(tpl.fields), i)
			if err != nil {
				return nil, err
			}
			slotPos := 0
			dst, err = appendStoredValueAsHashValue(dst, fieldValues[s:e], &slotPos, resolver)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	default:
		return nil, fmt.Errorf("collections: unknown template-v1 value kind %d", kind)
	}
}

func emitHashPatchedObject(dst []byte, obj *patchedTemplateObject, isRoot bool, resolver templateV1Resolver) ([]byte, error) {
	if isRoot {
		dst = append(dst, templateV1InsertDocumentMagic...)
		dst = append(dst, obj.record.hash[:]...)
	} else {
		dst = append(dst, templateV1KindObject)
		dst = append(dst, obj.record.hash[:]...)
	}
	for i := range obj.values {
		v := &obj.values[i]
		var err error
		if v.childObj != nil {
			dst, err = emitHashPatchedObject(dst, v.childObj, false, resolver)
		} else if v.hashRaw != nil {
			dst = append(dst, v.hashRaw...)
		} else if v.storedRaw != nil {
			pos := 0
			dst, err = appendStoredValueAsHashValue(dst, v.storedRaw, &pos, resolver)
		} else {
			return nil, errors.New("collections: empty patched field value")
		}
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func patchTemplateV1General(
	dst, current []byte,
	root templateV1ObjectRef,
	patches []TemplateV1FieldPatch,
	resolver templateV1Resolver,
	scratch *TemplateV1PatchScratch,
) ([]byte, bool, TemplateV1PatchStats, error) {
	b := patchGeneralBuilder{
		resolver: resolver,
		patches:  patches,
	}
	patchedRoot, err := b.buildPatchedObject(&root, scratch.parsed, 0)
	if err != nil {
		return nil, false, TemplateV1PatchStats{}, err
	}
	if !patchedRoot.changed {
		return current, false, TemplateV1PatchStats{UnchangedNoOp: 1}, nil
	}

	if !b.needsNewTemplate {
		out, err := emitStoredPatchedObject(dst[:0], patchedRoot, true, root.slotted)
		if err != nil {
			return nil, false, TemplateV1PatchStats{}, err
		}
		return out, true, TemplateV1PatchStats{TemplateReusedWithoutJSON: 1}, nil
	}

	// Emit canonical TD1I + TD1H envelope containing all new TD1T records.
	records := make([]templateV1Record, 0, len(b.newRecordsByHash))
	for _, rec := range b.newRecordsByHash {
		records = append(records, rec)
	}
	sort.Slice(records, func(i, j int) bool {
		return bytes.Compare(records[i].hash[:], records[j].hash[:]) < 0
	})

	out := dst[:0]
	out = append(out, templateV1InputMagic...)
	out = appendTemplateV1Uvarint(out, uint64(len(records)))
	for _, rec := range records {
		out = append(out, rec.hash[:]...)
		out = appendTemplateV1Uvarint(out, uint64(len(rec.raw)))
		out = append(out, rec.raw...)
	}
	out, err = emitHashPatchedObject(out, patchedRoot, true, resolver)
	if err != nil {
		return nil, false, TemplateV1PatchStats{}, err
	}
	return out, true, TemplateV1PatchStats{NewTemplatePrepared: 1}, nil
}

// --- Collection public API ---

// UpdateTemplateV1Patch applies value-typed field patches ($set/$inc/$unset) to
// a single document in a template-v1 collection.
func (c *Collection) UpdateTemplateV1Patch(docID []byte, patches []TemplateV1FieldPatch) (matched, modified bool, stats TemplateV1PatchStats, err error) {
	if c.RLSEnabled() {
		return false, false, stats, ErrRLSMissingPrincipal
	}
	return c.updateTemplateV1PatchValidated(docID, patches, false)
}

func (c *Collection) updateTemplateV1PatchValidated(docID []byte, patches []TemplateV1FieldPatch, trustedRowSchema bool) (matched, modified bool, stats TemplateV1PatchStats, err error) {
	if c == nil {
		return false, false, TemplateV1PatchStats{}, errCollectionNil
	}
	if !trustedRowSchema {
		if schema := c.currentMeta().Options.RowSchema; schema != nil {
			if err := validateTemplateV1PatchesAgainstRowSchema(patches, schema); err != nil {
				return false, false, TemplateV1PatchStats{}, err
			}
			var canonErr error
			patches, canonErr = canonicalizeRowSchemaBytesPatches(patches, schema)
			if canonErr != nil {
				return false, false, TemplateV1PatchStats{}, canonErr
			}
		}
	}
	if c.nativeJSON == nil {
		return c.legacyUpdateTemplateV1PatchSingle(docID, patches, trustedRowSchema)
	}
	items := [1]TemplateV1PatchBatchItem{{DocumentID: docID, Patches: patches}}
	results, stats, err := c.updateTemplateV1PatchBatchValidated(items[:], true, trustedRowSchema)
	if err != nil {
		return false, false, TemplateV1PatchStats{}, err
	}
	if len(results) == 0 {
		return false, false, stats, nil
	}
	return results[0].Matched, results[0].Modified, stats, nil
}

// UpdateTemplateV1PatchBatch applies value-typed field patches ($set/$inc/$unset)
// atomically across a batch of documents in a template-v1 collection.
func (c *Collection) UpdateTemplateV1PatchBatch(items []TemplateV1PatchBatchItem) ([]UpdateBatchResult, TemplateV1PatchStats, error) {
	if c.RLSEnabled() {
		return nil, TemplateV1PatchStats{}, ErrRLSMissingPrincipal
	}
	return c.updateTemplateV1PatchBatchValidated(items, false, false)
}

func (c *Collection) updateTemplateV1PatchBatchValidated(items []TemplateV1PatchBatchItem, prevalidated bool, trustedRowSchema bool) ([]UpdateBatchResult, TemplateV1PatchStats, error) {
	if c == nil {
		return nil, TemplateV1PatchStats{}, errCollectionNil
	}
	if !prevalidated {
		if schema := c.currentMeta().Options.RowSchema; schema != nil {
			var clonedItems []TemplateV1PatchBatchItem
			for i := range items {
				if err := validateTemplateV1PatchesAgainstRowSchema(items[i].Patches, schema); err != nil {
					return nil, TemplateV1PatchStats{}, err
				}
				canonPatches, canonErr := canonicalizeRowSchemaBytesPatches(items[i].Patches, schema)
				if canonErr != nil {
					return nil, TemplateV1PatchStats{}, canonErr
				}
				if len(canonPatches) > 0 && len(items[i].Patches) > 0 && &canonPatches[0] != &items[i].Patches[0] {
					if clonedItems == nil {
						clonedItems = make([]TemplateV1PatchBatchItem, len(items))
						copy(clonedItems, items)
					}
					clonedItems[i].Patches = canonPatches
				}
			}
			if clonedItems != nil {
				items = clonedItems
			}
		}
	}
	if c.nativeJSON != nil {
		return c.nativeUpdateTemplateV1PatchBatch(items, trustedRowSchema)
	}
	return c.legacyUpdateTemplateV1PatchBatch(items, trustedRowSchema)
}

func convertStoredTemplateV1ToHashDocument(dst []byte, stored []byte, resolver templateV1Resolver) ([]byte, error) {
	if resolver == nil {
		return nil, errTemplateV1MissingResolver
	}
	objRef, err := parseTemplateV1StoredDocument(stored)
	if err != nil {
		return nil, err
	}
	tpl, err := resolver.lookupTemplateV1(objRef.templateID)
	if err != nil {
		return nil, err
	}
	dst = append(dst, templateV1InsertDocumentMagic...)
	dst = append(dst, tpl.hash[:]...)
	if objRef.slotted {
		table, fieldValues, err := td1sSplitSlottedBody(objRef.values, objRef.wide, len(tpl.fields))
		if err != nil {
			return nil, err
		}
		for i := range tpl.fields {
			s, e, err := td1sSlotRange(table, fieldValues, objRef.wide, len(tpl.fields), i)
			if err != nil {
				return nil, err
			}
			slotPos := 0
			dst, err = appendStoredValueAsHashValue(dst, fieldValues[s:e], &slotPos, resolver)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	}
	pos := 0
	for range tpl.fields {
		dst, err = appendStoredValueAsHashValue(dst, objRef.values, &pos, resolver)
		if err != nil {
			return nil, err
		}
	}
	if pos != len(objRef.values) {
		return nil, errors.New("collections: trailing template-v1 stored document bytes")
	}
	return dst, nil
}

func wrapTemplateV1IngestEnvelope(records []templateV1Record, hashDoc []byte) []byte {
	sorted := make([]templateV1Record, len(records))
	copy(sorted, records)
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(sorted[i].hash[:], sorted[j].hash[:]) < 0
	})
	out := make([]byte, 0, len(hashDoc)+len(sorted)*64)
	out = append(out, templateV1InputMagic...)
	out = appendTemplateV1Uvarint(out, uint64(len(sorted)))
	for _, rec := range sorted {
		out = append(out, rec.hash[:]...)
		out = appendTemplateV1Uvarint(out, uint64(len(rec.raw)))
		out = append(out, rec.raw...)
	}
	return append(out, hashDoc...)
}

func templateV1PatchItemsMayTouchAnyIndex(meta *CollectionMeta, items []TemplateV1PatchBatchItem) bool {
	if !metaSupportsPrimaryOnlyNonIndexedUpdate(meta) {
		return true
	}
	for i := range items {
		for j := range items[i].Patches {
			if fieldPathMayTouchAnyIndex(meta, items[i].Patches[j].Path) {
				return true
			}
		}
	}
	return false
}

func (c *Collection) nativeUpdateTemplateV1PatchBatch(items []TemplateV1PatchBatchItem, trustedRowSchema bool) ([]UpdateBatchResult, TemplateV1PatchStats, error) {
	if c.manager.isClosing() {
		return nil, TemplateV1PatchStats{}, backenddb.ErrClosed
	}
	// Pre-validate all patch specs fail-closed before touching transaction state.
	workBuf := acquireTemplateV1PatchWorkBuf()
	for i := range items {
		if len(items[i].DocumentID) == 0 {
			releaseTemplateV1PatchWorkBuf(workBuf)
			return nil, TemplateV1PatchStats{}, updateBatchItemError(i, errors.New("collections: document ID cannot be empty"))
		}
		workBuf.scratch.reset()
		if err := validateAndParseTemplateV1Patches(items[i].Patches, &workBuf.scratch); err != nil {
			releaseTemplateV1PatchWorkBuf(workBuf)
			return nil, TemplateV1PatchStats{}, updateBatchItemError(i, err)
		}
	}
	releaseTemplateV1PatchWorkBuf(workBuf)

	var (
		results             []UpdateBatchResult
		stats               TemplateV1PatchStats
		committed           bool
		err                 error
		lastErr             error
		expectedIncarnation uint64
	)
	maxAttempts := 1
	if len(items) == 1 {
		maxAttempts = maxCollectionMutationRetries
	}
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if c.manager.isClosing() {
			return nil, TemplateV1PatchStats{}, backenddb.ErrClosed
		}
		var incarnationChanged bool
		results, stats, committed, incarnationChanged, err = c.nativeUpdateTemplateV1PatchBatchCommit(items, trustedRowSchema, &expectedIncarnation)
		if err != nil && !incarnationChanged && maxAttempts > 1 && nativeSingleMutationRetryable(err) {
			lastErr = err
			waitBeforeCollectionMutationRetry(attempt)
			continue
		}
		lastErr = nil
		break
	}
	if lastErr != nil {
		err = collectionMutationRetryExhausted(lastErr)
	}
	if err != nil {
		return nil, TemplateV1PatchStats{}, c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
	}
	if committed && c.db != nil {
		rawItems := make([]UpdateBatchItem, len(items))
		for i := range items {
			rawItems[i].DocumentID = items[i].DocumentID
		}
		err = commitAmbiguousError("UpdateTemplateV1PatchBatch vector index maintenance", c.notifyVectorIndexesUpdateBatch(rawItems, results))
		return results, stats, c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
	}
	return results, stats, nil
}

func (c *Collection) nativeUpdateTemplateV1PatchBatchCommit(items []TemplateV1PatchBatchItem, trustedRowSchema bool, expectedIncarnation *uint64) (results []UpdateBatchResult, stats TemplateV1PatchStats, committed bool, incarnationChanged bool, resultErr error) {
	lockVector, _, err := c.prepareNativeProducerMutationLock()
	if err != nil {
		return nil, TemplateV1PatchStats{}, false, false, err
	}
	defer lockVector.unlock()

	tx, err := c.nativeJSON.beginPreparedPooled(c.name)
	if err != nil {
		return nil, TemplateV1PatchStats{}, false, false, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, tx.releasePooled())
	}()

	if expectedIncarnation != nil {
		g := tx.binding(c.name)
		if g != nil {
			if *expectedIncarnation == 0 {
				*expectedIncarnation = g.incarnation
			} else if *expectedIncarnation != g.incarnation {
				return nil, TemplateV1PatchStats{}, false, true, backenddb.ErrConcurrentModification
			}
		}
	}

	results, stats, err = tx.updateTemplateV1PatchBatchInto(c.name, items, trustedRowSchema)
	if err != nil {
		return nil, TemplateV1PatchStats{}, false, false, err
	}
	if len(tx.members) != 0 {
		csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
		var csDrafts []changeEventDraft
		if csCaptured {
			csDrafts = c.buildTemplateV1PatchBatchChangeEvents(tx.binding(c.name), items, results)
		}
		err = tx.commitNativePlanWithJournal(false, nil, false, nil, nil, nil, nil, nil)
		accepted := err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)
		if accepted && len(csDrafts) > 0 {
			c.manager.emitChangeEvents(csDrafts)
		}
		c.manager.exitChangeStreamCommit(csExclusive)
		if err != nil {
			return nil, TemplateV1PatchStats{}, false, false, err
		}
		committed = true
	}
	return results, stats, committed, false, nil
}

type templateV1DomainCacheKey struct {
	dbID             uint64
	incarnation      uint64
	baseRoot         uint64
	catalogRoot      uint64
	interpretation   uint64
	sourceGeneration uint64
	pendingPtr       uintptr
	capturedPtr      uintptr
}

type templateV1IDCacheKey struct {
	domain templateV1DomainCacheKey
	id     uint64
}

type templateV1HashCacheKey struct {
	domain templateV1DomainCacheKey
	hash   [32]byte
}

type templateV1DBCleanup struct {
	wp   weak.Pointer[backenddb.DB]
	dbID uint64
}

const templateV1CommittedCacheMaxEntries = 256

type templateV1CommittedCache struct {
	mu       sync.RWMutex
	nextDBID uint64
	dbIDs    map[weak.Pointer[backenddb.DB]]uint64
	byID     map[templateV1IDCacheKey]*templateV1Template
	byHash   map[templateV1HashCacheKey]*templateV1Template
}

var globalTemplateV1CommittedCache templateV1CommittedCache

func evictTemplateV1DBCache(arg templateV1DBCleanup) {
	c := &globalTemplateV1CommittedCache
	c.mu.Lock()
	delete(c.dbIDs, arg.wp)
	for k := range c.byID {
		if k.domain.dbID == arg.dbID {
			delete(c.byID, k)
		}
	}
	for k := range c.byHash {
		if k.domain.dbID == arg.dbID {
			delete(c.byHash, k)
		}
	}
	c.mu.Unlock()
}

func (c *templateV1CommittedCache) dbID(db *backenddb.DB) uint64 {
	if db == nil {
		return 0
	}
	wp := weak.Make(db)
	c.mu.RLock()
	id, ok := c.dbIDs[wp]
	c.mu.RUnlock()
	if ok {
		return id
	}
	c.mu.Lock()
	if id, ok = c.dbIDs[wp]; ok {
		c.mu.Unlock()
		return id
	}
	if c.dbIDs == nil {
		c.dbIDs = make(map[weak.Pointer[backenddb.DB]]uint64, 8)
	}
	c.nextDBID++
	id = c.nextDBID
	c.dbIDs[wp] = id
	c.mu.Unlock()
	runtime.AddCleanup(db, evictTemplateV1DBCache, templateV1DBCleanup{wp: wp, dbID: id})
	return id
}

func (c *templateV1CommittedCache) lookupID(domain templateV1DomainCacheKey, id uint64) (*templateV1Template, bool) {
	c.mu.RLock()
	tpl := c.byID[templateV1IDCacheKey{domain: domain, id: id}]
	c.mu.RUnlock()
	return tpl, tpl != nil
}

func (c *templateV1CommittedCache) lookupHash(domain templateV1DomainCacheKey, hash [32]byte) (*templateV1Template, bool) {
	c.mu.RLock()
	tpl := c.byHash[templateV1HashCacheKey{domain: domain, hash: hash}]
	c.mu.RUnlock()
	return tpl, tpl != nil
}

func (c *templateV1CommittedCache) store(domain templateV1DomainCacheKey, tpl *templateV1Template) {
	if tpl == nil {
		return
	}
	c.mu.Lock()
	if c.byID == nil || len(c.byID) >= templateV1CommittedCacheMaxEntries {
		c.byID = make(map[templateV1IDCacheKey]*templateV1Template, 32)
		c.byHash = make(map[templateV1HashCacheKey]*templateV1Template, 32)
	}
	c.byID[templateV1IDCacheKey{domain: domain, id: tpl.id}] = tpl
	c.byHash[templateV1HashCacheKey{domain: domain, hash: tpl.hash}] = tpl
	c.mu.Unlock()
}

func nativeTemplateDomainCacheKey(g *nativeJSONTxnBinding) (templateV1DomainCacheKey, bool) {
	if g == nil || g.probe.database == nil || g.probe.collection == nil || len(g.templateRecords) != 0 {
		return templateV1DomainCacheKey{}, false
	}
	domain, ok := g.probe.collection.domains.Get("templates")
	if !ok || domain == nil {
		return templateV1DomainCacheKey{}, false
	}
	return templateV1DomainCacheKey{
		dbID:             globalTemplateV1CommittedCache.dbID(g.probe.database),
		incarnation:      g.probe.collection.incarnation,
		baseRoot:         domain.baseRoot,
		catalogRoot:      domain.catalogRoot,
		interpretation:   domain.interpretation,
		sourceGeneration: domain.sourceGeneration,
		pendingPtr:       uintptr(unsafe.Pointer(domain.pending)),
		capturedPtr:      uintptr(unsafe.Pointer(domain.captured)),
	}, true
}

type nativePatchMemoTemplateResolver struct {
	txn          *NativeJSONTxn
	binding      *nativeJSONTxnBinding
	base         templateV1Resolver
	domainKey    templateV1DomainCacheKey
	hasDomainKey bool
	localInline  [4]*templateV1Template
	localCount   int
	localExtra   []*templateV1Template
}

func (r *nativePatchMemoTemplateResolver) findLocalByID(id uint64) *templateV1Template {
	for i := 0; i < r.localCount; i++ {
		if r.localInline[i].id == id {
			return r.localInline[i]
		}
	}
	for _, tpl := range r.localExtra {
		if tpl.id == id {
			return tpl
		}
	}
	return nil
}

func (r *nativePatchMemoTemplateResolver) findLocalByHash(hash [32]byte) *templateV1Template {
	for i := 0; i < r.localCount; i++ {
		if r.localInline[i].hash == hash {
			return r.localInline[i]
		}
	}
	for _, tpl := range r.localExtra {
		if tpl.hash == hash {
			return tpl
		}
	}
	return nil
}

func (r *nativePatchMemoTemplateResolver) rememberLocal(tpl *templateV1Template) {
	if tpl == nil || r.findLocalByID(tpl.id) != nil {
		return
	}
	if r.localCount < len(r.localInline) {
		r.localInline[r.localCount] = tpl
		r.localCount++
		return
	}
	r.localExtra = append(r.localExtra, tpl)
}

func (r *nativePatchMemoTemplateResolver) trackTemplateKey(key []byte) error {
	ns := r.binding.namespace()
	ns.Domain = 2
	return r.txn.trackDependency(ns, txnhistory.PointEffect, key, nil)
}

func (r *nativePatchMemoTemplateResolver) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	if tpl := r.findLocalByID(id); tpl != nil {
		return tpl, nil
	}
	if r.hasDomainKey {
		if tpl, ok := globalTemplateV1CommittedCache.lookupID(r.domainKey, id); ok {
			var keyBuf [1 + binary.MaxVarintLen64]byte
			keyBuf[0] = 0x02
			n := binary.PutUvarint(keyBuf[1:], id)
			if err := r.trackTemplateKey(keyBuf[:1+n]); err != nil {
				return nil, err
			}
			r.rememberLocal(tpl)
			return tpl, nil
		}
	}
	tpl, err := r.base.lookupTemplateV1(id)
	if err != nil {
		return nil, err
	}
	if r.hasDomainKey && len(r.binding.templateRecords) == 0 {
		globalTemplateV1CommittedCache.store(r.domainKey, tpl)
	}
	r.rememberLocal(tpl)
	return tpl, nil
}

func (r *nativePatchMemoTemplateResolver) lookupTemplateV1ByHash(hash [32]byte) (*templateV1Template, error) {
	if tpl := r.findLocalByHash(hash); tpl != nil {
		return tpl, nil
	}
	if r.hasDomainKey {
		if tpl, ok := globalTemplateV1CommittedCache.lookupHash(r.domainKey, hash); ok {
			var hashKeyBuf [1 + 32]byte
			hashKeyBuf[0] = 0x01
			copy(hashKeyBuf[1:], hash[:])
			if err := r.trackTemplateKey(hashKeyBuf[:]); err != nil {
				return nil, err
			}
			var recKeyBuf [1 + binary.MaxVarintLen64]byte
			recKeyBuf[0] = 0x02
			n := binary.PutUvarint(recKeyBuf[1:], tpl.id)
			if err := r.trackTemplateKey(recKeyBuf[:1+n]); err != nil {
				return nil, err
			}
			r.rememberLocal(tpl)
			return tpl, nil
		}
	}
	tpl, err := r.base.lookupTemplateV1ByHash(hash)
	if err != nil {
		return nil, err
	}
	if r.hasDomainKey && len(r.binding.templateRecords) == 0 {
		globalTemplateV1CommittedCache.store(r.domainKey, tpl)
	}
	r.rememberLocal(tpl)
	return tpl, nil
}

func (r *nativePatchMemoTemplateResolver) nextTemplateV1ID() (uint64, error) {
	return r.base.nextTemplateV1ID()
}

func (t *NativeJSONTxn) updateTemplateV1PatchBatchInto(name string, items []TemplateV1PatchBatchItem, trustedRowSchema bool) (result []UpdateBatchResult, stats TemplateV1PatchStats, resultErr error) {
	if t == nil {
		return nil, TemplateV1PatchStats{}, backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return nil, TemplateV1PatchStats{}, backenddb.ErrClosed
	}
	if t.failure != nil {
		return nil, TemplateV1PatchStats{}, t.failure
	}
	defer func() {
		if resultErr != nil {
			t.failure = resultErr
		}
	}()

	g := t.binding(name)
	if g == nil {
		return nil, TemplateV1PatchStats{}, backenddb.ErrNativeSemanticUnsupported
	}
	if normalizedDocumentFormat(g.probe.meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
		return nil, TemplateV1PatchStats{}, ErrTemplateV1PatchRequiresTemplateV1
	}
	if len(items) == 0 {
		return nil, TemplateV1PatchStats{}, nil
	}
	g.resolvedFinal = nativeJSONResolvedFinalRows{}
	g.primaryOnlyBSONSet = false

	var docIDCharge uint64
	for _, item := range items {
		ids := memtable.COWAllocationCharge(uint64(len(item.DocumentID)))
		if ids > (^uint64(0)-docIDCharge)/2 {
			return nil, TemplateV1PatchStats{}, memtable.ErrCOWCapacity
		}
		docIDCharge += 2 * ids
	}
	if err := t.admitRowControlsAndExtra(g, len(items), docIDCharge); err != nil {
		return nil, TemplateV1PatchStats{}, err
	}
	for _, size := range [2]uint64{uint64(unsafe.Sizeof(int(0))), uint64(unsafe.Sizeof([]byte{}))} {
		if err := admitNativeInsertArray(len(items), size, func(n uint64) error { return t.admitStage(g, n) }); err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
	}

	primaryOnlyEligible := len(t.members) == 0 &&
		metaSupportsPrimaryOnlyNonIndexedUpdate(&g.probe.meta) &&
		g.typed == nil &&
		g.projection == nil &&
		len(g.templateRecords) == 0 &&
		!templateV1PatchItemsMayTouchAnyIndex(&g.probe.meta, items)

	var (
		planner  insertBatchPlanner
		runtimes []indexRuntime
		baseOpts collectionOptions
		err      error
	)
	if primaryOnlyEligible {
		baseOpts, err = collectionPlannerOptions(g.probe.meta)
		if err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
		baseOpts, err = t.templateOptions(g, baseOpts)
		if err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
		baseOpts.trustedRowSchema = trustedRowSchema
	} else {
		planner, err = nativeJSONInsertPlannerForSchema(g.probe.collection.schema, g.probe.meta)
		if err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
		runtimes, err = planner.indexRuntimes()
		if err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
		planner.options, err = t.templateOptions(g, planner.options)
		if err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
		planner.options.trustedRowSchema = trustedRowSchema
		baseOpts = planner.options
	}
	domainKey, hasDomainKey := nativeTemplateDomainCacheKey(g)
	memoResolver := &nativePatchMemoTemplateResolver{
		txn:          t,
		binding:      g,
		base:         baseOpts.templateResolver,
		domainKey:    domainKey,
		hasDomainKey: hasDomainKey,
	}
	g.templates = memoResolver
	baseOpts.templateResolver = memoResolver
	planner.options = baseOpts

	result = make([]UpdateBatchResult, len(items))
	var singleDoc [64]commitlog.CollectionDocument
	var docs []commitlog.CollectionDocument
	if len(items) <= len(singleDoc) {
		docs = singleDoc[:0]
	} else {
		docs = make([]commitlog.CollectionDocument, 0, len(items))
	}
	var singleChangedIdx [64]int
	var changedIndices []int
	if len(items) <= len(singleChangedIdx) {
		changedIndices = singleChangedIdx[:0]
	} else {
		changedIndices = make([]int, 0, len(items))
	}

	workBuf := acquireTemplateV1PatchWorkBuf()
	defer releaseTemplateV1PatchWorkBuf(workBuf)
	scratch := &workBuf.scratch
	patchDst := workBuf.patchDst[:0]
	// Track live in-batch document bytes, WAL docs index, and every new TD1T
	// record introduced anywhere in this batch so Command-WAL replay never
	// loses template definitions when a docID is patched multiple times or when
	// another doc in the same batch reuses a newly introduced template.
	var liveByID map[string][]byte
	var docIdxByID map[string]int
	var batchNewTemplates []templateV1Record
	var batchNewTemplateHashes map[[32]byte]struct{}
	allStoredTD1D := true

	for i := range items {
		item := items[i]
		row, err := t.touchNativeRowWithOptions(g, item.DocumentID, false, primaryOnlyEligible)
		if err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
		if row.current == nil {
			continue
		}
		result[i].Matched = true

		curDoc := row.current
		if liveByID != nil {
			if prev, ok := liveByID[string(row.id)]; ok {
				curDoc = prev
			}
		}

		patched, changed, itemStats, err := PatchTemplateV1StoredDocumentInto(patchDst[:0], curDoc, item.Patches, planner.options.templateResolver, scratch)
		if err != nil {
			return nil, TemplateV1PatchStats{}, updateBatchItemError(i, err)
		}
		stats.add(itemStats)
		if !changed {
			continue
		}
		patchDst = patched
		workBuf.patchDst = patched

		if err = t.admitRowDocument(g, row.id, patched); err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
		ownedDoc := bytes.Clone(patched)
		result[i].Modified = true

		if !hasTemplateV1Magic(ownedDoc, templateV1StoredMagic) {
			allStoredTD1D = false
			parsed, parseErr := parseTemplateV1InsertEnvelope(ownedDoc)
			if parseErr != nil {
				return nil, TemplateV1PatchStats{}, updateBatchItemError(i, parseErr)
			}
			if len(parsed.records) > 0 {
				if batchNewTemplateHashes == nil {
					batchNewTemplateHashes = make(map[[32]byte]struct{}, len(parsed.records))
				}
				for _, rec := range parsed.records {
					if _, seen := batchNewTemplateHashes[rec.hash]; !seen {
						batchNewTemplateHashes[rec.hash] = struct{}{}
						batchNewTemplates = append(batchNewTemplates, rec)
					}
				}
			}
		}

		// If this docID might be patched again later in the same batch, keep its
		// latest TD1D representation available and deduplicate WAL payload by ID.
		if len(items) > 1 {
			if liveByID == nil {
				liveByID = make(map[string][]byte, len(items))
				docIdxByID = make(map[string]int, len(items))
			}
			if hasTemplateV1Magic(ownedDoc, templateV1StoredMagic) {
				liveByID[string(row.id)] = ownedDoc
			} else {
				savedAllow := g.allowStored
				g.allowStored = false
				norm, nextOpts, prepErr := t.prepareTemplateDocuments(g, [][]byte{ownedDoc}, planner.options)
				g.allowStored = savedAllow
				if prepErr != nil {
					return nil, TemplateV1PatchStats{}, updateBatchItemError(i, prepErr)
				}
				planner.options = nextOpts
				liveByID[string(row.id)] = norm[0]
			}
			if prevIdx, exists := docIdxByID[string(row.id)]; exists {
				docs[prevIdx].Document = ownedDoc
				changedIndices[prevIdx] = i
				continue
			}
			docIdxByID[string(row.id)] = len(docs)
		}

		docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: ownedDoc})
		changedIndices = append(changedIndices, i)
	}

	if len(docs) == 0 {
		return result, stats, nil
	}

	// Primary-only non-indexed fast path: when all patched documents remained in
	// stored TD1D format with zero new templates and no patched path touches any
	// secondary/unique/text/vector index, skip full document validation and
	// secondary-index diffing and build the primary-only logical plan directly.
	if primaryOnlyEligible && allStoredTD1D && len(batchNewTemplates) == 0 && len(g.templateRecords) == 0 {
		for i := range docs {
			var row *nativeJSONRow
			if len(items) == 1 && len(g.rows.rows) == 1 {
				row = &g.rows.rows[0]
			} else {
				row = g.rows.find(docs[i].ID)
			}
			if row == nil {
				return nil, TemplateV1PatchStats{}, backenddb.ErrNativeSemanticUnsupported
			}
			row.current = docs[i].Document
			row.currentExclusive = false
			row.currentState = nil
			result[changedIndices[i]].Modified = true
		}
		var payload []byte
		if t.db == nil || t.db.CommandWALEnabled() || !t.pooled || t.rawStaged || len(t.members) != 0 {
			if err = t.admitMemberPayload(g, docs, nil); err != nil {
				return nil, TemplateV1PatchStats{}, err
			}
			if t.pooled && !t.rawStaged && len(t.members) == 0 {
				payload, err = commitlog.EncodeCollectionUpdateBatchByIDPayloadTo(t.updatePayloadBuf[:0], g.name, docs)
				if err != nil {
					return nil, TemplateV1PatchStats{}, err
				}
				t.updatePayloadBuf = payload
				if len(payload) >= 4096 {
					t.precomputedPayloadCRC = commitlog.ChecksumCommandPayload(payload)
					t.hasPrecomputedPayloadCRC = true
				}
			} else {
				payload, err = commitlog.EncodeCollectionUpdateBatchByIDPayload(g.name, docs)
				if err != nil {
					return nil, TemplateV1PatchStats{}, err
				}
			}
		}
		if err = t.appendNativeMember(g, commitlog.CommandKindCollectionUpdateBatchByID, commitlog.PayloadFormatCollectionUpdateBatchByIDV1, payload); err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
		if _, err = t.setPrimaryOnlyNativePlan(g); err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
		return result, stats, nil
	}

	if primaryOnlyEligible {
		// Fell back (e.g. a new template was introduced): initialize planner
		// runtimes now while preserving any updated templateResolver/options
		// accumulated during the item loop.
		updatedOpts := planner.options
		planner, err = nativeJSONInsertPlannerForSchema(g.probe.collection.schema, g.probe.meta)
		if err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
		runtimes, err = planner.indexRuntimes()
		if err != nil {
			return nil, TemplateV1PatchStats{}, err
		}
		planner.options = updatedOpts
	}

	// If any new templates were introduced during a multi-item batch, emit all
	// batch-new TD1T records on docs[0] and encode every WAL doc in canonical
	// TD1H hash form so uncheckpointed Command-WAL replay is 100% self-contained
	// and independent of template ID numbering.
	if len(batchNewTemplates) > 0 && len(items) > 1 {
		for i := range docs {
			var hashDoc []byte
			if hasTemplateV1Magic(docs[i].Document, templateV1StoredMagic) {
				hashDoc, err = convertStoredTemplateV1ToHashDocument(nil, docs[i].Document, planner.options.templateResolver)
				if err != nil {
					return nil, TemplateV1PatchStats{}, updateBatchItemError(changedIndices[i], err)
				}
			} else {
				parsed, parseErr := parseTemplateV1InsertEnvelope(docs[i].Document)
				if parseErr != nil {
					return nil, TemplateV1PatchStats{}, updateBatchItemError(changedIndices[i], parseErr)
				}
				hashDoc = docs[i].Document[parsed.hashDocumentOffset:]
			}
			if i == 0 {
				docs[i].Document = wrapTemplateV1IngestEnvelope(batchNewTemplates, hashDoc)
			} else {
				docs[i].Document = hashDoc
			}
		}
	}

	// Allow stored TD1D ONLY when no new templates were created in this batch.
	// Batches introducing new templates pass canonical TD1I+TD1H (and TD1H) into WAL.
	prevAllowStored := g.allowStored
	g.allowStored = len(batchNewTemplates) == 0
	defer func() { g.allowStored = prevAllowStored }()

	inputs := make([][]byte, len(docs))
	for i := range docs {
		inputs[i] = docs[i].Document
	}
	normalized, options, err := t.prepareTemplateDocuments(g, inputs, planner.options)
	if err != nil {
		return nil, TemplateV1PatchStats{}, fmt.Errorf("collections: template-v1 patch prepare: %w", err)
	}
	planner.options = options

	for i, document := range normalized {
		state, err := t.validateDocument(g, document, runtimes, planner.options, len(docs)-i)
		if err != nil {
			return nil, TemplateV1PatchStats{}, updateBatchItemError(changedIndices[i], err)
		}
		row := g.rows.find(docs[i].ID)
		if row == nil {
			return nil, TemplateV1PatchStats{}, backenddb.ErrNativeSemanticUnsupported
		}
		row.current = document
		row.currentState = state
		result[changedIndices[i]].Modified = true
	}

	if err = t.admitMemberPayload(g, docs, nil); err != nil {
		return nil, TemplateV1PatchStats{}, err
	}
	payload, err := commitlog.EncodeCollectionUpdateBatchByIDPayload(g.name, docs)
	if err != nil {
		return nil, TemplateV1PatchStats{}, err
	}
	if err = t.appendNativeMember(g, commitlog.CommandKindCollectionUpdateBatchByID, commitlog.PayloadFormatCollectionUpdateBatchByIDV1, payload); err != nil {
		return nil, TemplateV1PatchStats{}, err
	}
	return result, stats, nil
}

func (c *Collection) legacyUpdateTemplateV1PatchSingle(docID []byte, patches []TemplateV1FieldPatch, trustedRowSchema bool) (matched, modified bool, stats TemplateV1PatchStats, err error) {
	if c.db == nil {
		return false, false, TemplateV1PatchStats{}, errCollectionDBNil
	}
	if err := c.ensureWriteDomainOpen(); err != nil {
		return false, false, TemplateV1PatchStats{}, err
	}
	if len(docID) == 0 {
		return false, false, TemplateV1PatchStats{}, updateBatchItemError(0, errors.New("collections: document ID cannot be empty"))
	}
	var preScratch TemplateV1PatchScratch
	if err := validateAndParseTemplateV1Patches(patches, &preScratch); err != nil {
		return false, false, TemplateV1PatchStats{}, updateBatchItemError(0, err)
	}

	unlockSchema := c.lockCollectionSchemaRead()
	meta := c.metadataForIngress()
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
		unlockSchema()
		return false, false, TemplateV1PatchStats{}, ErrTemplateV1PatchRequiresTemplateV1
	}
	if err := c.validateUpdateIngressMeta(meta); err != nil {
		unlockSchema()
		return false, false, TemplateV1PatchStats{}, err
	}
	unlockSchema()

	workBuf := acquireTemplateV1PatchWorkBuf()
	defer releaseTemplateV1PatchWorkBuf(workBuf)
	var attemptStats TemplateV1PatchStats
	updateFn := func(current []byte, curResolver templateV1Resolver) ([]byte, bool, error) {
		attemptStats = TemplateV1PatchStats{}
		patched, changed, itemStats, patchErr := PatchTemplateV1StoredDocumentInto(workBuf.patchDst[:0], current, patches, curResolver, &workBuf.scratch)
		if patchErr != nil {
			return nil, false, patchErr
		}
		attemptStats = itemStats
		if !changed {
			return current, false, nil
		}
		workBuf.patchDst = patched
		return bytes.Clone(patched), true, nil
	}

	if combiner, domain := c.updateFastPathWithoutCreatingCombiner(); combiner != nil {
		matched, modified, err = combiner.updateTemplateV1(c, docID, updateFn, trustedRowSchema)
	} else if domain != nil {
		defer domain.finishInlineUpdateWithoutCombiner()
		domain.observeUpdateCombineInline()
		matched, modified, err = c.updateSingleInlineTemplateV1WithoutCombiner(domain, docID, updateFn, trustedRowSchema)
	} else if combiner := c.updateCombiner(); combiner != nil {
		matched, modified, err = combiner.updateTemplateV1(c, docID, updateFn, trustedRowSchema)
	} else {
		matched, modified, err = c.updateDirectTemplateV1(docID, updateFn, trustedRowSchema)
	}
	err = c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
	if err != nil {
		return false, false, TemplateV1PatchStats{}, err
	}
	if !matched {
		return false, false, TemplateV1PatchStats{}, nil
	}
	return matched, modified, attemptStats, nil
}

func (c *Collection) legacyUpdateTemplateV1PatchBatch(items []TemplateV1PatchBatchItem, trustedRowSchema bool) ([]UpdateBatchResult, TemplateV1PatchStats, error) {
	if c.db == nil {
		return nil, TemplateV1PatchStats{}, errCollectionDBNil
	}
	var preScratch TemplateV1PatchScratch
	for i := range items {
		if len(items[i].DocumentID) == 0 {
			return nil, TemplateV1PatchStats{}, updateBatchItemError(i, errors.New("collections: document ID cannot be empty"))
		}
		preScratch.reset()
		if err := validateAndParseTemplateV1Patches(items[i].Patches, &preScratch); err != nil {
			return nil, TemplateV1PatchStats{}, updateBatchItemError(i, err)
		}
	}

	unlockSchema := c.lockCollectionSchemaRead()
	defer unlockSchema()
	admissionState := c.lockCollectionCommandWALAdmission()
	admission := &admissionState
	defer admission.unlock()

	meta := c.currentMeta()
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
		return nil, TemplateV1PatchStats{}, ErrTemplateV1PatchRequiresTemplateV1
	}
	if len(items) == 0 {
		return nil, TemplateV1PatchStats{}, nil
	}

	var scratch TemplateV1PatchScratch
	// Group duplicate DocumentIDs so Command-WAL payload never receives duplicate IDs.
	// Track original item indices for each unique DocumentID.
	type groupedPatch struct {
		id          []byte
		itemIndices []int
	}
	groups := make([]groupedPatch, 0, len(items))
	groupByID := make(map[string]int, len(items))
	for i := range items {
		k := string(items[i].DocumentID)
		if idx, ok := groupByID[k]; ok {
			groups[idx].itemIndices = append(groups[idx].itemIndices, i)
		} else {
			groupByID[k] = len(groups)
			groups = append(groups, groupedPatch{
				id:          bytes.Clone(items[i].DocumentID),
				itemIndices: []int{i},
			})
		}
	}
	results := make([]UpdateBatchResult, len(items))
	groupStats := make([]TemplateV1PatchStats, len(groups))
	ownedItems := make([]updateBatchItem, len(groups))
	for gi := range groups {
		groupIdx := gi
		grp := groups[gi]
		ownedItems[gi] = updateBatchItem{
			UpdateBatchItem: UpdateBatchItem{
				DocumentID: grp.id,
			},
			updateWithResolver: func(current []byte, curResolver templateV1Resolver) ([]byte, bool, error) {
				cur := current
				anyChanged := false
				var attemptStats TemplateV1PatchStats
				var groupNewTemplates []templateV1Record
				var groupNewHashes map[[32]byte]struct{}
				for _, itemIdx := range grp.itemIndices {
					results[itemIdx] = UpdateBatchResult{Matched: true}
					patched, changed, itemStats, err := PatchTemplateV1StoredDocumentInto(nil, cur, items[itemIdx].Patches, curResolver, &scratch)
					if err != nil {
						return nil, false, err
					}
					attemptStats.add(itemStats)
					if changed {
						results[itemIdx].Modified = true
						anyChanged = true
						if hasTemplateV1Magic(patched, templateV1StoredMagic) {
							cur = patched
						} else {
							parsed, parseErr := parseTemplateV1InsertEnvelope(patched)
							if parseErr != nil {
								return nil, false, parseErr
							}
							if len(parsed.records) > 0 {
								if groupNewHashes == nil {
									groupNewHashes = make(map[[32]byte]struct{}, len(parsed.records))
								}
								for _, rec := range parsed.records {
									if _, seen := groupNewHashes[rec.hash]; !seen {
										groupNewHashes[rec.hash] = struct{}{}
										groupNewTemplates = append(groupNewTemplates, rec)
									}
								}
							}
							norm, _, _, nextResolver, prepErr := prepareTemplateV1InsertDocuments([][]byte{patched}, curResolver, false, false)
							if prepErr != nil {
								return nil, false, prepErr
							}
							cur = norm[0]
							curResolver = nextResolver
						}
					}
				}
				groupStats[groupIdx] = attemptStats
				if anyChanged && len(groupNewTemplates) > 0 {
					hashDoc, convErr := convertStoredTemplateV1ToHashDocument(nil, cur, curResolver)
					if convErr != nil {
						return nil, false, convErr
					}
					return wrapTemplateV1IngestEnvelope(groupNewTemplates, hashDoc), true, nil
				}
				return cur, anyChanged, nil
			},
			allowTemplateV1StoredDocument: true,
			trustedRowSchema:              trustedRowSchema,
		}
	}

	groupResults, batched, err := c.updateBatchOwnedItemsWithCommandWALIntent(ownedItems, updateBatchModeNoSecondaryUniqueIndexChanges, nil, admission)
	if err == nil && !batched {
		groupResults, _, err = c.updateBatchOwnedItemsWithCommandWALIntent(ownedItems, updateBatchModeAny, nil, admission)
	}
	if err != nil {
		return nil, TemplateV1PatchStats{}, err
	}
	var stats TemplateV1PatchStats
	for gi, grp := range groups {
		if !groupResults[gi].Matched {
			for _, itemIdx := range grp.itemIndices {
				results[itemIdx] = UpdateBatchResult{}
			}
			continue
		}
		stats.add(groupStats[gi])
	}
	rawItems := make([]UpdateBatchItem, len(ownedItems))
	for i := range ownedItems {
		rawItems[i] = ownedItems[i].UpdateBatchItem
	}
	err = commitAmbiguousError("UpdateTemplateV1PatchBatch vector index maintenance", c.notifyVectorIndexesUpdateBatch(rawItems, groupResults))
	return results, stats, c.invalidateVectorIndexCoverageOnAcceptedMutation(err)
}

// parseExactJSONInteger parses a strict RFC 8259 JSON number in O(len(raw))
// time with zero heap allocations and returns its exact integer sign and
// magnitude if and only if the JSON number equals an exact integer in
// [-math.MaxUint64, math.MaxUint64]. Signed zero ("-0", "-0.0") normalizes to
// (neg=false, mag=0, ok=true).
func parseExactJSONInteger(raw []byte) (neg bool, mag uint64, ok bool) {
	n := len(raw)
	if n == 0 {
		return false, 0, false
	}
	pos := 0
	if raw[pos] == '-' {
		neg = true
		pos++
		if pos >= n {
			return false, 0, false
		}
	}

	var (
		hasNonZero    bool
		overflow      bool
		pendingZeros  int64
		trailingZeros int64
		fracDigits    int64
	)
	pushDigit := func(ch byte) {
		if ch == '0' {
			if hasNonZero {
				pendingZeros++
				trailingZeros++
			}
			return
		}
		if !hasNonZero {
			hasNonZero = true
			mag = uint64(ch - '0')
			return
		}
		trailingZeros = 0
		if !overflow {
			for pendingZeros > 0 {
				if mag > math.MaxUint64/10 {
					overflow = true
					break
				}
				mag *= 10
				pendingZeros--
			}
			if !overflow {
				d := uint64(ch - '0')
				if mag > (math.MaxUint64-d)/10 {
					overflow = true
				} else {
					mag = mag*10 + d
				}
			}
		}
		pendingZeros = 0
	}

	// Integer part: '0' | [1-9][0-9]*
	if raw[pos] == '0' {
		pos++
		if pos < n && raw[pos] >= '0' && raw[pos] <= '9' {
			return false, 0, false
		}
	} else if raw[pos] >= '1' && raw[pos] <= '9' {
		for pos < n && raw[pos] >= '0' && raw[pos] <= '9' {
			pushDigit(raw[pos])
			pos++
		}
	} else {
		return false, 0, false
	}

	// Optional fractional part: '.' [0-9]+
	if pos < n && raw[pos] == '.' {
		pos++
		fracStart := pos
		for pos < n && raw[pos] >= '0' && raw[pos] <= '9' {
			pushDigit(raw[pos])
			pos++
		}
		if pos == fracStart {
			return false, 0, false
		}
		fracDigits = int64(pos - fracStart)
	}

	// Optional exponent part: [eE] [+-]? [0-9]+
	var exp int64
	if pos < n && (raw[pos] == 'e' || raw[pos] == 'E') {
		pos++
		expNeg := false
		if pos < n && (raw[pos] == '+' || raw[pos] == '-') {
			expNeg = raw[pos] == '-'
			pos++
		}
		expStart := pos
		clamp := int64(n) + 32
		var expMag int64
		for pos < n && raw[pos] >= '0' && raw[pos] <= '9' {
			if expMag < clamp {
				expMag = expMag*10 + int64(raw[pos]-'0')
				if expMag > clamp {
					expMag = clamp
				}
			}
			pos++
		}
		if pos == expStart {
			return false, 0, false
		}
		if expNeg {
			exp = -expMag
		} else {
			exp = expMag
		}
	}

	if pos != n {
		return false, 0, false
	}
	if !hasNonZero {
		return false, 0, true
	}
	if overflow {
		return false, 0, false
	}
	effectiveExp := exp + trailingZeros - fracDigits
	if effectiveExp < 0 || effectiveExp > 20 {
		return false, 0, false
	}
	for i := int64(0); i < effectiveExp; i++ {
		if mag > math.MaxUint64/10 {
			return false, 0, false
		}
		mag *= 10
	}
	return neg, mag, true
}

func exactJSONNumberInt64(raw []byte) (int64, bool) {
	neg, mag, ok := parseExactJSONInteger(raw)
	if !ok {
		return 0, false
	}
	if !neg {
		if mag > math.MaxInt64 {
			return 0, false
		}
		return int64(mag), true
	}
	if mag > uint64(math.MaxInt64)+1 {
		return 0, false
	}
	if mag == uint64(math.MaxInt64)+1 {
		return math.MinInt64, true
	}
	return -int64(mag), true
}

func exactJSONNumberUint64(raw []byte) (uint64, bool) {
	neg, mag, ok := parseExactJSONInteger(raw)
	if !ok || neg {
		return 0, false
	}
	return mag, true
}
