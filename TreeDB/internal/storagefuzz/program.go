package storagefuzz

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
)

const (
	// ProgramVersion is the current wire format version for compact op-streams.
	ProgramVersion uint8 = 1

	// LargeLaneFanoutValueBytes is 36 KiB, intentionally straddling TreeDB's
	// 32 KiB AdaptiveLaneFanoutMinBytes multi-lane Command WAL dispatch threshold.
	LargeLaneFanoutValueBytes = 36 << 10

	// MaxProgramOps bounds decoded operation counts for native fuzz inputs.
	MaxProgramOps = 256

	// MaxBatchSubOps bounds sub-operations per decoded atomic batch.
	MaxBatchSubOps = 16

	// MaxKeyBytes bounds decoded key length.
	MaxKeyBytes = 64

	// MaxValueBytes bounds decoded materialized value length.
	MaxValueBytes = 64 << 10

	// MaxProgramMaterializedBytes caps the cumulative materialized value bytes
	// across all Set/BatchSet operations in a single decoded Program so native
	// fuzz inputs cannot exhaust worker memory.
	MaxProgramMaterializedBytes = 4 << 20

	// NumSnapshotSlots is the fixed slot count for held snapshots in a program.
	NumSnapshotSlots = 4
)

var (
	// ErrUnsupportedProgramVersion indicates a program byte stream starts with
	// an unknown wire version.
	ErrUnsupportedProgramVersion = errors.New("storagefuzz: unsupported program version")
)

// ValueClass selects the size tier of a compact value descriptor.
type ValueClass uint8

const (
	// ValEmpty represents a present 0-byte value ([]byte{}).
	ValEmpty ValueClass = iota
	// ValInline represents a small inline value (1..32 bytes).
	ValInline
	// ValVLogSmall represents a small value-log pointer value (64..512 bytes).
	ValVLogSmall
	// ValVLogMedium represents a medium value-log pointer value (512..4096 bytes).
	ValVLogMedium
	// ValLargeLaneFanout represents a 36 KiB payload straddling the 32 KiB
	// multi-lane Command WAL fan-out threshold.
	ValLargeLaneFanout
	valueClassCount
)

// ValuePattern controls compressibility of materialized payloads.
type ValuePattern uint8

const (
	// ValPatternCompressible produces highly repetitive data ideal for dict/block compression.
	ValPatternCompressible ValuePattern = iota
	// ValPatternStructured produces semi-compressible JSON-like key/value text.
	ValPatternStructured
	// ValPatternIncompressible produces pseudo-random high-entropy bytes.
	ValPatternIncompressible
	valuePatternCount
)

// ValueDesc is a compact, deterministic descriptor for a byte value.
// Large payloads (including 36 KiB) are encoded in 5 bytes on the wire.
type ValueDesc struct {
	Class   ValueClass
	Pattern ValuePattern
	Seed    uint16
	Length  uint32
}

// Materialize expands the descriptor into a deterministic non-nil byte slice.
func (d ValueDesc) Materialize() []byte {
	n := d.EffectiveLength()
	if n == 0 {
		return []byte{}
	}
	out := make([]byte, n)
	switch d.Pattern % valuePatternCount {
	case ValPatternCompressible:
		// Repeated 32-byte phrase parameterized by seed.
		var phrase [32]byte
		for i := range phrase {
			phrase[i] = byte('a' + (int(d.Seed)+i)%26)
		}
		binary.LittleEndian.PutUint16(phrase[0:2], d.Seed)
		for off := 0; off < n; off += len(phrase) {
			copy(out[off:], phrase[:])
		}
	case ValPatternStructured:
		// Repeated structured JSON-like record with varying numeric suffix.
		rec := fmt.Sprintf(`{"k":"field_%04x","tag":"treedb_storagefuzz","seq":%05d,"pad":"aaaaaaaaaaaa"}`, d.Seed, d.Seed%997)
		recBytes := []byte(rec)
		for off := 0; off < n; off += len(recBytes) {
			copy(out[off:], recBytes)
		}
		// Stamp offset bytes so distinct blocks aren't trivially identical.
		for off := 0; off+4 <= n; off += 128 {
			binary.LittleEndian.PutUint32(out[off:off+4], uint32(off)^uint32(d.Seed))
		}
	default:
		// Deterministic xorshift64* pseudo-random stream (incompressible).
		state := uint64(d.Seed)*0x9e3779b97f4a7c15 ^ uint64(n)*0xbf58476d1ce4e5b9 ^ 0x2545f4914f6cdd1d
		if state == 0 {
			state = 0x2545f4914f6cdd1d
		}
		i := 0
		for i+8 <= n {
			state ^= state >> 12
			state ^= state << 25
			state ^= state >> 27
			v := state * 0x2545f4914f6cdd1d
			binary.LittleEndian.PutUint64(out[i:i+8], v)
			i += 8
		}
		if i < n {
			state ^= state >> 12
			state ^= state << 25
			state ^= state >> 27
			v := state * 0x2545f4914f6cdd1d
			var tail [8]byte
			binary.LittleEndian.PutUint64(tail[:], v)
			copy(out[i:], tail[:n-i])
		}
	}
	return out
}

// EffectiveLength returns the clamped byte length produced by Materialize.
func (d ValueDesc) EffectiveLength() int {
	switch d.Class % valueClassCount {
	case ValEmpty:
		return 0
	case ValInline:
		if d.Length == 0 || d.Length > 32 {
			return int(1 + (d.Length % 32))
		}
		return int(d.Length)
	case ValVLogSmall:
		if d.Length < 64 || d.Length > 512 {
			return 64 + int(d.Length%(512-64+1))
		}
		return int(d.Length)
	case ValVLogMedium:
		if d.Length < 512 || d.Length > 4096 {
			return 512 + int(d.Length%(4096-512+1))
		}
		return int(d.Length)
	case ValLargeLaneFanout:
		if d.Length < LargeLaneFanoutValueBytes || d.Length > MaxValueBytes {
			return LargeLaneFanoutValueBytes
		}
		return int(d.Length)
	default:
		return 0
	}
}

// OpKind identifies an operation in a storagefuzz Program.
type OpKind uint8

const (
	OpSet OpKind = iota
	OpSetSync
	OpDelete
	OpDeleteSync
	OpDeleteRange
	OpBatch
	OpGet
	OpAcquireSnapshot
	OpVerifySnapshot
	OpReleaseSnapshot
	OpCheckpoint
	OpCloseAndReopen
	opKindCount
)

func (k OpKind) String() string {
	switch k {
	case OpSet:
		return "Set"
	case OpSetSync:
		return "SetSync"
	case OpDelete:
		return "Delete"
	case OpDeleteSync:
		return "DeleteSync"
	case OpDeleteRange:
		return "DeleteRange"
	case OpBatch:
		return "Batch"
	case OpGet:
		return "Get"
	case OpAcquireSnapshot:
		return "AcquireSnapshot"
	case OpVerifySnapshot:
		return "VerifySnapshot"
	case OpReleaseSnapshot:
		return "ReleaseSnapshot"
	case OpCheckpoint:
		return "Checkpoint"
	case OpCloseAndReopen:
		return "CloseAndReopen"
	default:
		return fmt.Sprintf("OpKind(%d)", k)
	}
}

// BatchOpKind identifies a sub-operation inside an atomic OpBatch.
type BatchOpKind uint8

const (
	BatchSet BatchOpKind = iota
	BatchDelete
	BatchDeleteRange
	batchOpKindCount
)

// BatchOp is a single mutation staged inside an atomic Batch in submission order.
type BatchOp struct {
	Kind     BatchOpKind
	Key      []byte
	Value    ValueDesc
	Start    []byte
	End      []byte
	HasStart bool
	HasEnd   bool
}

// RangeBounds returns (start, end) with nil representing an open bound and
// non-nil []byte{} representing a concrete empty bound.
func (b BatchOp) RangeBounds() (start, end []byte) {
	if b.HasStart {
		if b.Start == nil {
			start = []byte{}
		} else {
			start = b.Start
		}
	}
	if b.HasEnd {
		if b.End == nil {
			end = []byte{}
		} else {
			end = b.End
		}
	}
	return start, end
}

// Op is a single decoded operation in a Program.
type Op struct {
	Kind     OpKind
	Key      []byte
	Value    ValueDesc
	Start    []byte
	End      []byte
	HasStart bool
	HasEnd   bool
	Sync     bool
	BatchOps []BatchOp
	SnapSlot uint8
}

// RangeBounds returns (start, end) with nil representing an open bound and
// non-nil []byte{} representing a concrete empty bound.
func (o Op) RangeBounds() (start, end []byte) {
	if o.HasStart {
		if o.Start == nil {
			start = []byte{}
		} else {
			start = o.Start
		}
	}
	if o.HasEnd {
		if o.End == nil {
			end = []byte{}
		} else {
			end = o.End
		}
	}
	return start, end
}

// Program is a decoded, deterministic sequence of storage operations.
type Program struct {
	Version    uint8
	ConfigByte uint8
	Ops        []Op
}

// GenConfig parameterizes deterministic seed-based Program generation.
type GenConfig struct {
	MaxOps           int
	KeySpace         int
	AllowLargeValues bool
	AllowDeleteRange bool
	AllowSnapshots   bool
	AllowReopen      bool
	AllowEmptyKey    bool
	MaxBatchOps      int
	ConfigByte       uint8
}

// DefaultGenConfig returns balanced generator defaults covering all value tiers,
// range deletes, batches, snapshots, checkpoints, and reopens.
func DefaultGenConfig() GenConfig {
	return GenConfig{
		MaxOps:           64,
		KeySpace:         32,
		AllowLargeValues: true,
		AllowDeleteRange: true,
		AllowSnapshots:   true,
		AllowReopen:      true,
		AllowEmptyKey:    true,
		MaxBatchOps:      6,
	}
}

// GenerateProgram deterministically generates a compact versioned op-stream
// from seed and cfg. The returned bytes are directly consumable by both
// DecodeProgram and native FuzzStorageKV.
func GenerateProgram(seed int64, cfg GenConfig) []byte {
	if cfg.MaxOps <= 0 {
		cfg.MaxOps = 64
	}
	if cfg.MaxOps > MaxProgramOps {
		cfg.MaxOps = MaxProgramOps
	}
	if cfg.KeySpace <= 0 {
		cfg.KeySpace = 32
	}
	if cfg.MaxBatchOps <= 0 {
		cfg.MaxBatchOps = 6
	}
	if cfg.MaxBatchOps > MaxBatchSubOps {
		cfg.MaxBatchOps = MaxBatchSubOps
	}

	rng := rand.New(rand.NewSource(seed))
	keys := buildKeyPool(cfg.KeySpace, cfg.AllowEmptyKey)

	pickKey := func() []byte {
		k := keys[rng.Intn(len(keys))]
		out := make([]byte, len(k))
		copy(out, k)
		return out
	}

	pickValue := func() ValueDesc {
		roll := rng.Intn(100)
		var cls ValueClass
		var length uint32
		switch {
		case roll < 12:
			cls = ValEmpty
			length = 0
		case roll < 42:
			cls = ValInline
			length = uint32(1 + rng.Intn(32))
		case roll < 70:
			cls = ValVLogSmall
			length = uint32(64 + rng.Intn(512-64+1))
		case roll < 92 || !cfg.AllowLargeValues:
			cls = ValVLogMedium
			length = uint32(512 + rng.Intn(4096-512+1))
		default:
			cls = ValLargeLaneFanout
			length = LargeLaneFanoutValueBytes
		}
		return ValueDesc{
			Class:   cls,
			Pattern: ValuePattern(rng.Intn(int(valuePatternCount))),
			Seed:    uint16(rng.Intn(1 << 16)),
			Length:  length,
		}
	}

	pickBounds := func() (start, end []byte, hasStart, hasEnd bool) {
		switch rng.Intn(6) {
		case 0:
			// Fully unbounded [nil, nil)
			return nil, nil, false, false
		case 1:
			// Open lower [nil, k)
			return nil, pickKey(), false, true
		case 2:
			// Open upper [k, nil)
			return pickKey(), nil, true, false
		case 3:
			// Concrete empty bound edge cases: ["", k) or [nil, "")
			if rng.Intn(2) == 0 {
				return []byte{}, pickKey(), true, true
			}
			return nil, []byte{}, false, true
		default:
			a := pickKey()
			b := pickKey()
			// Occasionally leave reversed/equal to exercise noop DeleteRange.
			if rng.Intn(5) != 0 && string(a) > string(b) {
				a, b = b, a
			}
			return a, b, true, true
		}
	}

	numOps := cfg.MaxOps
	if numOps > 16 {
		numOps = 16 + rng.Intn(cfg.MaxOps-15)
	}

	prog := Program{
		Version:    ProgramVersion,
		ConfigByte: cfg.ConfigByte,
		Ops:        make([]Op, 0, numOps),
	}

	for i := 0; i < numOps; i++ {
		roll := rng.Intn(100)
		var op Op
		switch {
		case roll < 22:
			op = Op{Kind: OpSet, Key: pickKey(), Value: pickValue()}
		case roll < 32:
			op = Op{Kind: OpSetSync, Key: pickKey(), Value: pickValue()}
		case roll < 42:
			op = Op{Kind: OpDelete, Key: pickKey()}
		case roll < 48:
			op = Op{Kind: OpDeleteSync, Key: pickKey()}
		case roll < 56 && cfg.AllowDeleteRange:
			s, e, hs, he := pickBounds()
			op = Op{Kind: OpDeleteRange, Start: s, End: e, HasStart: hs, HasEnd: he}
		case roll < 70:
			nSub := 1 + rng.Intn(cfg.MaxBatchOps)
			subs := make([]BatchOp, 0, nSub)
			for j := 0; j < nSub; j++ {
				subRoll := rng.Intn(10)
				switch {
				case subRoll < 6:
					subs = append(subs, BatchOp{Kind: BatchSet, Key: pickKey(), Value: pickValue()})
				case subRoll < 8 || !cfg.AllowDeleteRange:
					subs = append(subs, BatchOp{Kind: BatchDelete, Key: pickKey()})
				default:
					s, e, hs, he := pickBounds()
					subs = append(subs, BatchOp{Kind: BatchDeleteRange, Start: s, End: e, HasStart: hs, HasEnd: he})
				}
			}
			op = Op{Kind: OpBatch, Sync: rng.Intn(2) == 0, BatchOps: subs}
		case roll < 80:
			op = Op{Kind: OpGet, Key: pickKey()}
		case roll < 86 && cfg.AllowSnapshots:
			s, e, hs, he := pickBounds()
			op = Op{Kind: OpAcquireSnapshot, SnapSlot: uint8(rng.Intn(NumSnapshotSlots)), Start: s, End: e, HasStart: hs, HasEnd: he}
		case roll < 91 && cfg.AllowSnapshots:
			s, e, hs, he := pickBounds()
			op = Op{Kind: OpVerifySnapshot, SnapSlot: uint8(rng.Intn(NumSnapshotSlots)), Start: s, End: e, HasStart: hs, HasEnd: he}
		case roll < 94 && cfg.AllowSnapshots:
			op = Op{Kind: OpReleaseSnapshot, SnapSlot: uint8(rng.Intn(NumSnapshotSlots))}
		case roll < 97:
			op = Op{Kind: OpCheckpoint}
		case cfg.AllowReopen:
			op = Op{Kind: OpCloseAndReopen}
		default:
			op = Op{Kind: OpCheckpoint}
		}
		prog.Ops = append(prog.Ops, op)
	}

	return EncodeProgram(prog)
}

func buildKeyPool(keySpace int, allowEmpty bool) [][]byte {
	keys := make([][]byte, 0, keySpace+1)
	if allowEmpty {
		keys = append(keys, []byte{})
	}
	// Shared-prefix buckets exercise leaf prefix compression and DeleteRange boundaries.
	prefixes := []string{"a/", "k/00/", "k/01/", "z/"}
	for i := 0; i < keySpace; i++ {
		p := prefixes[i%len(prefixes)]
		keys = append(keys, []byte(fmt.Sprintf("%s%03d", p, i)))
	}
	return keys
}

// EncodeProgram serializes p into the compact versioned wire format.
func EncodeProgram(p Program) []byte {
	ver := p.Version
	if ver == 0 {
		ver = ProgramVersion
	}
	buf := make([]byte, 0, 2+len(p.Ops)*12)
	buf = append(buf, ver, p.ConfigByte)

	appendBytes := func(b []byte) {
		if len(b) > MaxKeyBytes {
			b = b[:MaxKeyBytes]
		}
		buf = append(buf, byte(len(b)))
		buf = append(buf, b...)
	}
	appendBounds := func(start, end []byte, hasStart, hasEnd bool) {
		var flags byte
		if hasStart {
			flags |= 1
		}
		if hasEnd {
			flags |= 2
		}
		buf = append(buf, flags)
		if hasStart {
			appendBytes(start)
		}
		if hasEnd {
			appendBytes(end)
		}
	}
	appendVal := func(v ValueDesc) {
		cls := uint8(v.Class % valueClassCount)
		pat := uint8(v.Pattern % valuePatternCount)
		buf = append(buf, (cls&0x0f)|((pat&0x0f)<<4))
		buf = binary.LittleEndian.AppendUint16(buf, v.Seed)
		length := uint16(v.EffectiveLength())
		if v.EffectiveLength() > 0xffff {
			length = 0xffff
		}
		buf = binary.LittleEndian.AppendUint16(buf, length)
	}

	for _, op := range p.Ops {
		buf = append(buf, byte(op.Kind))
		switch op.Kind {
		case OpSet, OpSetSync:
			appendBytes(op.Key)
			appendVal(op.Value)
		case OpDelete, OpDeleteSync, OpGet:
			appendBytes(op.Key)
		case OpDeleteRange:
			appendBounds(op.Start, op.End, op.HasStart, op.HasEnd)
		case OpBatch:
			var syncByte byte
			if op.Sync {
				syncByte = 1
			}
			n := len(op.BatchOps)
			if n > MaxBatchSubOps {
				n = MaxBatchSubOps
			}
			buf = append(buf, syncByte, byte(n))
			for i := 0; i < n; i++ {
				sub := op.BatchOps[i]
				buf = append(buf, byte(sub.Kind))
				switch sub.Kind {
				case BatchSet:
					appendBytes(sub.Key)
					appendVal(sub.Value)
				case BatchDelete:
					appendBytes(sub.Key)
				case BatchDeleteRange:
					appendBounds(sub.Start, sub.End, sub.HasStart, sub.HasEnd)
				}
			}
		case OpAcquireSnapshot, OpVerifySnapshot:
			buf = append(buf, op.SnapSlot%NumSnapshotSlots)
			appendBounds(op.Start, op.End, op.HasStart, op.HasEnd)
		case OpReleaseSnapshot:
			buf = append(buf, op.SnapSlot%NumSnapshotSlots)
		case OpCheckpoint, OpCloseAndReopen:
			// No payload bytes.
		}
	}
	return buf
}

// DecodeProgram decodes a compact versioned op-stream produced by
// GenerateProgram, EncodeProgram, or mutated by Go's native fuzzer.
// Trailing truncated operations stop decoding cleanly so fuzzer mutations
// remain productive; unknown wire versions return ErrUnsupportedProgramVersion.
func DecodeProgram(data []byte) (Program, error) {
	if len(data) == 0 {
		return Program{Version: ProgramVersion}, nil
	}
	ver := data[0]
	if ver != ProgramVersion {
		return Program{}, fmt.Errorf("%w: got %d want %d", ErrUnsupportedProgramVersion, ver, ProgramVersion)
	}
	prog := Program{Version: ver}
	if len(data) < 2 {
		return prog, nil
	}
	prog.ConfigByte = data[1]
	pos := 2

	readByte := func() (byte, bool) {
		if pos >= len(data) {
			return 0, false
		}
		b := data[pos]
		pos++
		return b, true
	}
	readBytes := func() ([]byte, bool) {
		nByte, ok := readByte()
		if !ok {
			return nil, false
		}
		n := int(nByte)
		if n > MaxKeyBytes {
			n = MaxKeyBytes
		}
		if pos+n > len(data) {
			return nil, false
		}
		out := make([]byte, n)
		copy(out, data[pos:pos+n])
		pos += n
		return out, true
	}
	readBounds := func() (start, end []byte, hasStart, hasEnd, ok bool) {
		flags, ok := readByte()
		if !ok {
			return nil, nil, false, false, false
		}
		hasStart = (flags & 1) != 0
		hasEnd = (flags & 2) != 0
		if hasStart {
			start, ok = readBytes()
			if !ok {
				return nil, nil, false, false, false
			}
		}
		if hasEnd {
			end, ok = readBytes()
			if !ok {
				return nil, nil, false, false, false
			}
		}
		return start, end, hasStart, hasEnd, true
	}
	readVal := func() (ValueDesc, bool) {
		if pos+5 > len(data) {
			return ValueDesc{}, false
		}
		meta := data[pos]
		seed := binary.LittleEndian.Uint16(data[pos+1 : pos+3])
		length := binary.LittleEndian.Uint16(data[pos+3 : pos+5])
		pos += 5
		cls := ValueClass(meta&0x0f) % valueClassCount
		pat := ValuePattern((meta>>4)&0x0f) % valuePatternCount
		return ValueDesc{
			Class:   cls,
			Pattern: pat,
			Seed:    seed,
			Length:  uint32(length),
		}, true
	}

	materializedBytes := 0

	for pos < len(data) && len(prog.Ops) < MaxProgramOps {
		rawKind, ok := readByte()
		if !ok {
			break
		}
		kind := OpKind(rawKind % byte(opKindCount))
		var op Op
		op.Kind = kind
		switch kind {
		case OpSet, OpSetSync:
			k, ok := readBytes()
			if !ok {
				return prog, nil
			}
			v, ok := readVal()
			if !ok {
				return prog, nil
			}
			valLen := v.EffectiveLength()
			if materializedBytes+valLen > MaxProgramMaterializedBytes {
				return prog, nil
			}
			materializedBytes += valLen
			op.Key = k
			op.Value = v
		case OpDelete, OpDeleteSync, OpGet:
			k, ok := readBytes()
			if !ok {
				return prog, nil
			}
			op.Key = k
		case OpDeleteRange:
			s, e, hs, he, ok := readBounds()
			if !ok {
				return prog, nil
			}
			op.Start, op.End, op.HasStart, op.HasEnd = s, e, hs, he
		case OpBatch:
			syncByte, ok := readByte()
			if !ok {
				return prog, nil
			}
			countByte, ok := readByte()
			if !ok {
				return prog, nil
			}
			op.Sync = (syncByte & 1) != 0
			n := int(countByte % (MaxBatchSubOps + 1))
			subs := make([]BatchOp, 0, n)
			batchBytes := 0
			for i := 0; i < n; i++ {
				rawSub, ok := readByte()
				if !ok {
					return prog, nil
				}
				subKind := BatchOpKind(rawSub % byte(batchOpKindCount))
				var sub BatchOp
				sub.Kind = subKind
				switch subKind {
				case BatchSet:
					k, ok := readBytes()
					if !ok {
						return prog, nil
					}
					v, ok := readVal()
					if !ok {
						return prog, nil
					}
					valLen := v.EffectiveLength()
					if materializedBytes+batchBytes+valLen > MaxProgramMaterializedBytes {
						return prog, nil
					}
					batchBytes += valLen
					sub.Key = k
					sub.Value = v
				case BatchDelete:
					k, ok := readBytes()
					if !ok {
						return prog, nil
					}
					sub.Key = k
				case BatchDeleteRange:
					s, e, hs, he, ok := readBounds()
					if !ok {
						return prog, nil
					}
					sub.Start, sub.End, sub.HasStart, sub.HasEnd = s, e, hs, he
				}
				subs = append(subs, sub)
			}
			materializedBytes += batchBytes
			op.BatchOps = subs
		case OpAcquireSnapshot, OpVerifySnapshot:
			slot, ok := readByte()
			if !ok {
				return prog, nil
			}
			s, e, hs, he, ok := readBounds()
			if !ok {
				return prog, nil
			}
			op.SnapSlot = slot % NumSnapshotSlots
			op.Start, op.End, op.HasStart, op.HasEnd = s, e, hs, he
		case OpReleaseSnapshot:
			slot, ok := readByte()
			if !ok {
				return prog, nil
			}
			op.SnapSlot = slot % NumSnapshotSlots
		case OpCheckpoint, OpCloseAndReopen:
			// No payload bytes.
		}
		prog.Ops = append(prog.Ops, op)
	}

	return prog, nil
}
