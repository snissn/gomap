package nativewire

import (
	"encoding/binary"
	"math"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

func appendVarintU64(dst []byte, v uint64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], v)
	return append(dst, buf[:n]...)
}

func appendVarintI64(dst []byte, v int64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutVarint(buf[:], v)
	return append(dst, buf[:n]...)
}

func appendLenBytes(dst, b []byte) []byte {
	dst = appendVarintU64(dst, uint64(len(b)))
	return append(dst, b...)
}

func appendLenString(dst []byte, s string) []byte {
	dst = appendVarintU64(dst, uint64(len(s)))
	return append(dst, s...)
}

func appendBoolByte(dst []byte, b bool) []byte {
	if b {
		return append(dst, 1)
	}
	return append(dst, 0)
}

type tier1Reader struct {
	b   []byte
	off int
}

func (r *tier1Reader) readByte() (byte, error) {
	if r.off >= len(r.b) {
		return 0, protocolError(iwire.ErrMalformedFrame, "truncated tier1 payload")
	}
	v := r.b[r.off]
	r.off++
	return v, nil
}

func (r *tier1Reader) readBool() (bool, error) {
	b, err := r.readByte()
	return b != 0, err
}

func (r *tier1Reader) readUvarint() (uint64, error) {
	v, n := binary.Uvarint(r.b[r.off:])
	if n <= 0 {
		return 0, protocolError(iwire.ErrMalformedFrame, "invalid uvarint in tier1 payload")
	}
	r.off += n
	return v, nil
}

func (r *tier1Reader) readVarint() (int64, error) {
	v, n := binary.Varint(r.b[r.off:])
	if n <= 0 {
		return 0, protocolError(iwire.ErrMalformedFrame, "invalid varint in tier1 payload")
	}
	r.off += n
	return v, nil
}

func (r *tier1Reader) readU64LE() (uint64, error) {
	if len(r.b)-r.off < 8 {
		return 0, protocolError(iwire.ErrMalformedFrame, "truncated uint64 in tier1 payload")
	}
	v := binary.LittleEndian.Uint64(r.b[r.off : r.off+8])
	r.off += 8
	return v, nil
}

func (r *tier1Reader) readBytes() ([]byte, error) {
	n, err := r.readUvarint()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(r.b)-r.off) {
		return nil, protocolError(iwire.ErrMalformedFrame, "tier1 byte slice exceeds payload")
	}
	if n == 0 {
		return nil, nil
	}
	out := r.b[r.off : r.off+int(n)]
	r.off += int(n)
	return out, nil
}

func (r *tier1Reader) readString() (string, error) {
	b, err := r.readBytes()
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func appendFieldValue(dst []byte, v collections.FieldValue) []byte {
	dst = append(dst, byte(v.Kind))
	switch v.Kind {
	case collections.FieldValueNull:
	case collections.FieldValueBool:
		dst = appendBoolByte(dst, v.Bool)
	case collections.FieldValueInt32, collections.FieldValueInt64, collections.FieldValueDateTime:
		dst = appendVarintI64(dst, v.Int64)
	case collections.FieldValueFloat64:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], math.Float64bits(v.Float64))
		dst = append(dst, buf[:]...)
	case collections.FieldValueString:
		dst = appendLenString(dst, v.Str)
	case collections.FieldValueBytes, collections.FieldValueRawJSON:
		dst = appendLenBytes(dst, v.Bytes)
	case collections.FieldValueTimestamp:
		dst = appendVarintU64(dst, uint64(v.TimestampT))
		dst = appendVarintU64(dst, uint64(v.TimestampI))
	case collections.FieldValueObjectID:
		dst = append(dst, v.ObjectID[:]...)
	case collections.FieldValueRawBSON:
		dst = append(dst, v.BSONType)
		dst = appendLenBytes(dst, v.Bytes)
	}
	return dst
}

func (r *tier1Reader) readFieldValue() (collections.FieldValue, error) {
	kind, err := r.readByte()
	if err != nil {
		return collections.FieldValue{}, err
	}
	v := collections.FieldValue{Kind: collections.FieldValueKind(kind)}
	switch v.Kind {
	case collections.FieldValueNull:
	case collections.FieldValueBool:
		v.Bool, err = r.readBool()
	case collections.FieldValueInt32, collections.FieldValueInt64, collections.FieldValueDateTime:
		v.Int64, err = r.readVarint()
	case collections.FieldValueFloat64:
		var bits uint64
		bits, err = r.readU64LE()
		v.Float64 = math.Float64frombits(bits)
	case collections.FieldValueString:
		v.Str, err = r.readString()
	case collections.FieldValueBytes, collections.FieldValueRawJSON:
		v.Bytes, err = r.readBytes()
	case collections.FieldValueTimestamp:
		var t, inc uint64
		t, err = r.readUvarint()
		if err == nil {
			inc, err = r.readUvarint()
		}
		v.TimestampT = uint32(t)
		v.TimestampI = uint32(inc)
	case collections.FieldValueObjectID:
		if len(r.b)-r.off < 12 {
			return collections.FieldValue{}, protocolError(iwire.ErrMalformedFrame, "truncated objectid in tier1 payload")
		}
		copy(v.ObjectID[:], r.b[r.off:r.off+12])
		r.off += 12
	case collections.FieldValueRawBSON:
		v.BSONType, err = r.readByte()
		if err == nil {
			v.Bytes, err = r.readBytes()
		}
	default:
		return collections.FieldValue{}, protocolError(iwire.ErrMalformedFrame, "unknown FieldValue kind %d", kind)
	}
	return v, err
}

const (
	documentFilterWireLogicalFlag   uint64 = 1 << 62
	documentFilterWireMaxPredicates uint64 = 1024
	documentFilterWireMaxValues     uint64 = 4096
	documentFilterWireMaxBranches   uint64 = 256
	documentFilterWireMaxDepth      int    = 16
	documentFilterWireMaxRegexLen   int    = 4096

	documentFilterLogicalFlagOr  byte = 1 << 0
	documentFilterLogicalFlagNor byte = 1 << 1
	documentFilterLogicalFlagNot byte = 1 << 2
	documentFilterLogicalMask    byte = documentFilterLogicalFlagOr | documentFilterLogicalFlagNor | documentFilterLogicalFlagNot
)

func appendDocumentFilter(dst []byte, f collections.DocumentFilter) []byte {
	dst = appendVarintU64(dst, uint64(f.MaxScanDocuments))
	hasLogical := len(f.Or) > 0 || len(f.Nor) > 0 || f.Not != nil
	predHeader := uint64(len(f.Predicates))
	if hasLogical {
		predHeader |= documentFilterWireLogicalFlag
	}
	dst = appendVarintU64(dst, predHeader)
	for i := range f.Predicates {
		p := &f.Predicates[i]
		dst = appendLenString(dst, p.Field)
		dst = append(dst, byte(p.Op))
		dst = appendFieldValue(dst, p.Value)
		dst = appendVarintU64(dst, uint64(len(p.Values)))
		for j := range p.Values {
			dst = appendFieldValue(dst, p.Values[j])
		}
		switch p.Op {
		case collections.FilterOpRegex:
			dst = appendLenString(dst, p.RegexOptions)
		case collections.FilterOpElemMatch:
			if p.ElemMatch != nil {
				dst = appendBoolByte(dst, true)
				dst = appendDocumentFilter(dst, *p.ElemMatch)
			} else {
				dst = appendBoolByte(dst, false)
			}
		case collections.FilterOpMod:
			dst = appendVarintI64(dst, p.ModDivisor)
			dst = appendVarintI64(dst, p.ModRemainder)
		}
	}
	if hasLogical {
		var flags byte
		if len(f.Or) > 0 {
			flags |= documentFilterLogicalFlagOr
		}
		if len(f.Nor) > 0 {
			flags |= documentFilterLogicalFlagNor
		}
		if f.Not != nil {
			flags |= documentFilterLogicalFlagNot
		}
		dst = append(dst, flags)
		if len(f.Or) > 0 {
			dst = appendVarintU64(dst, uint64(len(f.Or)))
			for i := range f.Or {
				dst = appendDocumentFilter(dst, f.Or[i])
			}
		}
		if len(f.Nor) > 0 {
			dst = appendVarintU64(dst, uint64(len(f.Nor)))
			for i := range f.Nor {
				dst = appendDocumentFilter(dst, f.Nor[i])
			}
		}
		if f.Not != nil {
			dst = appendDocumentFilter(dst, *f.Not)
		}
	}
	return dst
}

func (r *tier1Reader) readDocumentFilter() (collections.DocumentFilter, error) {
	return r.readDocumentFilterDepth(0)
}

func (r *tier1Reader) readDocumentFilterDepth(depth int) (collections.DocumentFilter, error) {
	if depth > documentFilterWireMaxDepth {
		return collections.DocumentFilter{}, protocolError(iwire.ErrResourceExhausted, "filter nesting depth %d exceeds max %d", depth, documentFilterWireMaxDepth)
	}
	maxScan, err := r.readUvarint()
	if err != nil {
		return collections.DocumentFilter{}, err
	}
	rawPreds, err := r.readUvarint()
	if err != nil {
		return collections.DocumentFilter{}, err
	}
	hasLogical := (rawPreds & documentFilterWireLogicalFlag) != 0
	nPreds := rawPreds &^ documentFilterWireLogicalFlag
	if nPreds > documentFilterWireMaxPredicates {
		return collections.DocumentFilter{}, protocolError(iwire.ErrResourceExhausted, "too many filter predicates %d", nPreds)
	}
	f := collections.DocumentFilter{MaxScanDocuments: int(maxScan)}
	if nPreds > 0 {
		f.Predicates = make([]collections.FieldPredicate, int(nPreds))
	}
	for i := 0; i < int(nPreds); i++ {
		field, err := r.readString()
		if err != nil {
			return collections.DocumentFilter{}, err
		}
		opByte, err := r.readByte()
		if err != nil {
			return collections.DocumentFilter{}, err
		}
		op := collections.FilterOp(opByte)
		val, err := r.readFieldValue()
		if err != nil {
			return collections.DocumentFilter{}, err
		}
		nVals, err := r.readUvarint()
		if err != nil {
			return collections.DocumentFilter{}, err
		}
		if nVals > documentFilterWireMaxValues {
			return collections.DocumentFilter{}, protocolError(iwire.ErrResourceExhausted, "too many predicate values %d", nVals)
		}
		var vals []collections.FieldValue
		if nVals > 0 {
			vals = make([]collections.FieldValue, int(nVals))
			for j := 0; j < int(nVals); j++ {
				vals[j], err = r.readFieldValue()
				if err != nil {
					return collections.DocumentFilter{}, err
				}
			}
		}
		pred := collections.FieldPredicate{
			Field:  field,
			Op:     op,
			Value:  val,
			Values: vals,
		}
		switch op {
		case collections.FilterOpRegex:
			if val.Kind == collections.FieldValueString && len(val.Str) > documentFilterWireMaxRegexLen {
				return collections.DocumentFilter{}, protocolError(iwire.ErrResourceExhausted, "regex pattern length %d exceeds max %d", len(val.Str), documentFilterWireMaxRegexLen)
			}
			pred.RegexOptions, err = r.readString()
			if err != nil {
				return collections.DocumentFilter{}, err
			}
			if len(pred.RegexOptions) > 16 {
				return collections.DocumentFilter{}, protocolError(iwire.ErrMalformedFrame, "regex options too long: %d", len(pred.RegexOptions))
			}
		case collections.FilterOpElemMatch:
			hasSub, err := r.readBool()
			if err != nil {
				return collections.DocumentFilter{}, err
			}
			if hasSub {
				sub, err := r.readDocumentFilterDepth(depth + 1)
				if err != nil {
					return collections.DocumentFilter{}, err
				}
				pred.ElemMatch = &sub
			}
		case collections.FilterOpMod:
			pred.ModDivisor, err = r.readVarint()
			if err != nil {
				return collections.DocumentFilter{}, err
			}
			pred.ModRemainder, err = r.readVarint()
			if err != nil {
				return collections.DocumentFilter{}, err
			}
		}
		f.Predicates[i] = pred
	}
	if hasLogical {
		flags, err := r.readByte()
		if err != nil {
			return collections.DocumentFilter{}, err
		}
		if flags&^documentFilterLogicalMask != 0 {
			return collections.DocumentFilter{}, protocolError(iwire.ErrMalformedFrame, "unknown document filter logical flags 0x%x", flags)
		}
		if flags&documentFilterLogicalFlagOr != 0 {
			nOr, err := r.readUvarint()
			if err != nil {
				return collections.DocumentFilter{}, err
			}
			if nOr > documentFilterWireMaxBranches {
				return collections.DocumentFilter{}, protocolError(iwire.ErrResourceExhausted, "too many $or branches %d", nOr)
			}
			if nOr > 0 {
				f.Or = make([]collections.DocumentFilter, int(nOr))
				for i := 0; i < int(nOr); i++ {
					f.Or[i], err = r.readDocumentFilterDepth(depth + 1)
					if err != nil {
						return collections.DocumentFilter{}, err
					}
				}
			}
		}
		if flags&documentFilterLogicalFlagNor != 0 {
			nNor, err := r.readUvarint()
			if err != nil {
				return collections.DocumentFilter{}, err
			}
			if nNor > documentFilterWireMaxBranches {
				return collections.DocumentFilter{}, protocolError(iwire.ErrResourceExhausted, "too many $nor branches %d", nNor)
			}
			if nNor > 0 {
				f.Nor = make([]collections.DocumentFilter, int(nNor))
				for i := 0; i < int(nNor); i++ {
					f.Nor[i], err = r.readDocumentFilterDepth(depth + 1)
					if err != nil {
						return collections.DocumentFilter{}, err
					}
				}
			}
		}
		if flags&documentFilterLogicalFlagNot != 0 {
			sub, err := r.readDocumentFilterDepth(depth + 1)
			if err != nil {
				return collections.DocumentFilter{}, err
			}
			f.Not = &sub
		}
	}
	return f, nil
}

func appendDocumentMutation(dst []byte, m collections.DocumentMutation) []byte {
	if m.Now.IsZero() {
		dst = appendVarintI64(dst, 0)
	} else {
		dst = appendVarintI64(dst, m.Now.UTC().UnixNano())
	}
	dst = appendVarintU64(dst, uint64(len(m.Ops)))
	for i := range m.Ops {
		op := &m.Ops[i]
		dst = append(dst, byte(op.Op))
		dst = appendLenString(dst, op.Path)
		dst = appendLenString(dst, op.TargetPath)
		dst = appendFieldValue(dst, op.Value)
		dst = appendBoolByte(dst, op.HasEach)
		dst = appendVarintU64(dst, uint64(len(op.Values)))
		for j := range op.Values {
			dst = appendFieldValue(dst, op.Values[j])
		}
		var flags byte
		if op.Slice != nil {
			flags |= 1 << 0
		}
		if op.Position != nil {
			flags |= 1 << 1
		}
		if op.CurrentDateTimestamp {
			flags |= 1 << 2
		}
		dst = append(dst, flags)
		if op.Slice != nil {
			dst = appendVarintI64(dst, int64(*op.Slice))
		}
		if op.Position != nil {
			dst = appendVarintI64(dst, int64(*op.Position))
		}
		dst = append(dst, byte(op.PopDirection))
	}
	return dst
}

func (r *tier1Reader) readDocumentMutation() (collections.DocumentMutation, error) {
	nowNano, err := r.readVarint()
	if err != nil {
		return collections.DocumentMutation{}, err
	}
	nOps, err := r.readUvarint()
	if err != nil {
		return collections.DocumentMutation{}, err
	}
	if nOps > 1024 {
		return collections.DocumentMutation{}, protocolError(iwire.ErrResourceExhausted, "too many mutation ops %d", nOps)
	}
	m := collections.DocumentMutation{}
	if nowNano != 0 {
		m.Now = time.Unix(0, nowNano).UTC()
	}
	if nOps > 0 {
		m.Ops = make([]collections.FieldMutation, int(nOps))
	}
	for i := 0; i < int(nOps); i++ {
		opByte, err := r.readByte()
		if err != nil {
			return collections.DocumentMutation{}, err
		}
		path, err := r.readString()
		if err != nil {
			return collections.DocumentMutation{}, err
		}
		targetPath, err := r.readString()
		if err != nil {
			return collections.DocumentMutation{}, err
		}
		val, err := r.readFieldValue()
		if err != nil {
			return collections.DocumentMutation{}, err
		}
		hasEach, err := r.readBool()
		if err != nil {
			return collections.DocumentMutation{}, err
		}
		nVals, err := r.readUvarint()
		if err != nil {
			return collections.DocumentMutation{}, err
		}
		if nVals > 4096 {
			return collections.DocumentMutation{}, protocolError(iwire.ErrResourceExhausted, "too many mutation values %d", nVals)
		}
		var vals []collections.FieldValue
		if nVals > 0 {
			vals = make([]collections.FieldValue, int(nVals))
			for j := 0; j < int(nVals); j++ {
				vals[j], err = r.readFieldValue()
				if err != nil {
					return collections.DocumentMutation{}, err
				}
			}
		}
		flags, err := r.readByte()
		if err != nil {
			return collections.DocumentMutation{}, err
		}
		var slicePtr, posPtr *int
		if flags&(1<<0) != 0 {
			sv, err := r.readVarint()
			if err != nil {
				return collections.DocumentMutation{}, err
			}
			v := int(sv)
			slicePtr = &v
		}
		if flags&(1<<1) != 0 {
			pv, err := r.readVarint()
			if err != nil {
				return collections.DocumentMutation{}, err
			}
			v := int(pv)
			posPtr = &v
		}
		popDir, err := r.readByte()
		if err != nil {
			return collections.DocumentMutation{}, err
		}
		m.Ops[i] = collections.FieldMutation{
			Op:                   collections.FieldMutationOp(opByte),
			Path:                 path,
			TargetPath:           targetPath,
			Value:                val,
			HasEach:              hasEach,
			Values:               vals,
			Slice:                slicePtr,
			Position:             posPtr,
			PopDirection:         int8(popDir),
			CurrentDateTimestamp: flags&(1<<2) != 0,
		}
	}
	return m, nil
}

// --- MutateDocuments wire payload ---

type mutateDocumentsWireReq struct {
	ByID          bool
	DocumentID    []byte
	Filter        collections.DocumentFilter
	Mutation      collections.DocumentMutation
	Multi         bool
	Upsert        bool
	UpsertID      []byte
	UpsertIDValue *collections.FieldValue
	MaxScan       int
	BatchSize     int
}

func appendMutateDocumentsReq(dst []byte, req mutateDocumentsWireReq) []byte {
	var flags byte
	if req.ByID {
		flags |= 1 << 0
	}
	if req.Multi {
		flags |= 1 << 1
	}
	if req.Upsert {
		flags |= 1 << 2
	}
	if req.UpsertIDValue != nil {
		flags |= 1 << 3
	}
	dst = append(dst, flags)
	if req.ByID {
		dst = appendLenBytes(dst, req.DocumentID)
	} else {
		dst = appendDocumentFilter(dst, req.Filter)
	}
	dst = appendDocumentMutation(dst, req.Mutation)
	dst = appendLenBytes(dst, req.UpsertID)
	if req.UpsertIDValue != nil {
		dst = appendFieldValue(dst, *req.UpsertIDValue)
	}
	dst = appendVarintU64(dst, uint64(req.MaxScan))
	dst = appendVarintU64(dst, uint64(req.BatchSize))
	return dst
}

func decodeMutateDocumentsReq(raw []byte) (mutateDocumentsWireReq, error) {
	r := tier1Reader{b: raw}
	flags, err := r.readByte()
	if err != nil {
		return mutateDocumentsWireReq{}, err
	}
	req := mutateDocumentsWireReq{
		ByID:   flags&(1<<0) != 0,
		Multi:  flags&(1<<1) != 0,
		Upsert: flags&(1<<2) != 0,
	}
	if req.ByID {
		req.DocumentID, err = r.readBytes()
	} else {
		req.Filter, err = r.readDocumentFilter()
	}
	if err != nil {
		return mutateDocumentsWireReq{}, err
	}
	req.Mutation, err = r.readDocumentMutation()
	if err != nil {
		return mutateDocumentsWireReq{}, err
	}
	req.UpsertID, err = r.readBytes()
	if err != nil {
		return mutateDocumentsWireReq{}, err
	}
	if flags&(1<<3) != 0 {
		v, err := r.readFieldValue()
		if err != nil {
			return mutateDocumentsWireReq{}, err
		}
		req.UpsertIDValue = &v
	}
	maxScan, err := r.readUvarint()
	if err != nil {
		return mutateDocumentsWireReq{}, err
	}
	batchSize, err := r.readUvarint()
	if err != nil {
		return mutateDocumentsWireReq{}, err
	}
	req.MaxScan = int(maxScan)
	req.BatchSize = int(batchSize)
	return req, nil
}

func appendMutateResult(dst []byte, res collections.MutateResult) []byte {
	dst = appendVarintI64(dst, res.MatchedCount)
	dst = appendVarintI64(dst, res.ModifiedCount)
	dst = appendBoolByte(dst, res.Upserted)
	dst = appendLenBytes(dst, res.UpsertedID)
	return dst
}

func decodeMutateResult(raw []byte) (collections.MutateResult, error) {
	r := tier1Reader{b: raw}
	matched, err := r.readVarint()
	if err != nil {
		return collections.MutateResult{}, err
	}
	modified, err := r.readVarint()
	if err != nil {
		return collections.MutateResult{}, err
	}
	upserted, err := r.readBool()
	if err != nil {
		return collections.MutateResult{}, err
	}
	upsertedID, err := r.readBytes()
	if err != nil {
		return collections.MutateResult{}, err
	}
	return collections.MutateResult{
		MatchedCount:  matched,
		ModifiedCount: modified,
		Upserted:      upserted,
		UpsertedID:    upsertedID,
	}, nil
}

// --- DeleteByFilter wire payload ---

type deleteByFilterWireReq struct {
	Filter collections.DocumentFilter
	Opts   collections.DeleteByFilterOptions
}

func appendDeleteByFilterReq(dst []byte, req deleteByFilterWireReq) []byte {
	dst = appendBoolByte(dst, req.Opts.Multi)
	dst = appendVarintU64(dst, uint64(req.Opts.MaxScanDocuments))
	dst = appendVarintU64(dst, uint64(req.Opts.BatchSize))
	dst = appendDocumentFilter(dst, req.Filter)
	return dst
}

func decodeDeleteByFilterReq(raw []byte) (deleteByFilterWireReq, error) {
	r := tier1Reader{b: raw}
	multi, err := r.readBool()
	if err != nil {
		return deleteByFilterWireReq{}, err
	}
	maxScan, err := r.readUvarint()
	if err != nil {
		return deleteByFilterWireReq{}, err
	}
	batchSize, err := r.readUvarint()
	if err != nil {
		return deleteByFilterWireReq{}, err
	}
	filter, err := r.readDocumentFilter()
	if err != nil {
		return deleteByFilterWireReq{}, err
	}
	return deleteByFilterWireReq{
		Filter: filter,
		Opts: collections.DeleteByFilterOptions{
			Multi:            multi,
			MaxScanDocuments: int(maxScan),
			BatchSize:        int(batchSize),
		},
	}, nil
}

// --- FindAndModify wire payload ---

func appendFindAndModifyReq(dst []byte, req collections.FindAndModifyRequest) []byte {
	var flags byte
	if req.Remove {
		flags |= 1 << 0
	}
	if req.ReturnNew {
		flags |= 1 << 1
	}
	if req.Upsert {
		flags |= 1 << 2
	}
	if req.Sort != nil {
		flags |= 1 << 3
	}
	if req.Mutation != nil {
		flags |= 1 << 4
	}
	if req.UpsertIDValue != nil {
		flags |= 1 << 5
	}
	if len(req.DocumentID) > 0 {
		flags |= 1 << 6
	}
	dst = append(dst, flags)
	dst = appendDocumentFilter(dst, req.Filter)
	if req.Sort != nil {
		dst = appendLenString(dst, req.Sort.Field)
		dst = appendBoolByte(dst, req.Sort.Descending)
	}
	dst = appendLenBytes(dst, req.Replacement)
	if req.Mutation != nil {
		dst = appendDocumentMutation(dst, *req.Mutation)
	}
	dst = appendLenBytes(dst, req.UpsertID)
	if req.UpsertIDValue != nil {
		dst = appendFieldValue(dst, *req.UpsertIDValue)
	}
	dst = appendVarintU64(dst, uint64(len(req.Fields)))
	for _, f := range req.Fields {
		dst = appendLenString(dst, f)
	}
	dst = appendVarintU64(dst, uint64(req.MaxScanDocuments))
	dst = appendVarintU64(dst, uint64(req.MaxResponseBytes))
	if len(req.DocumentID) > 0 {
		dst = appendLenBytes(dst, req.DocumentID)
	}
	return dst
}

func decodeFindAndModifyReq(raw []byte) (collections.FindAndModifyRequest, error) {
	r := tier1Reader{b: raw}
	flags, err := r.readByte()
	if err != nil {
		return collections.FindAndModifyRequest{}, err
	}
	req := collections.FindAndModifyRequest{
		Remove:    flags&(1<<0) != 0,
		ReturnNew: flags&(1<<1) != 0,
		Upsert:    flags&(1<<2) != 0,
	}
	req.Filter, err = r.readDocumentFilter()
	if err != nil {
		return collections.FindAndModifyRequest{}, err
	}
	if flags&(1<<3) != 0 {
		field, err := r.readString()
		if err != nil {
			return collections.FindAndModifyRequest{}, err
		}
		desc, err := r.readBool()
		if err != nil {
			return collections.FindAndModifyRequest{}, err
		}
		req.Sort = &collections.FindAndModifySort{Field: field, Descending: desc}
	}
	req.Replacement, err = r.readBytes()
	if err != nil {
		return collections.FindAndModifyRequest{}, err
	}
	if flags&(1<<4) != 0 {
		m, err := r.readDocumentMutation()
		if err != nil {
			return collections.FindAndModifyRequest{}, err
		}
		req.Mutation = &m
	}
	req.UpsertID, err = r.readBytes()
	if err != nil {
		return collections.FindAndModifyRequest{}, err
	}
	if flags&(1<<5) != 0 {
		v, err := r.readFieldValue()
		if err != nil {
			return collections.FindAndModifyRequest{}, err
		}
		req.UpsertIDValue = &v
	}
	nFields, err := r.readUvarint()
	if err != nil {
		return collections.FindAndModifyRequest{}, err
	}
	if nFields > 1024 {
		return collections.FindAndModifyRequest{}, protocolError(iwire.ErrResourceExhausted, "too many projection fields %d", nFields)
	}
	if nFields > 0 {
		req.Fields = make([]string, int(nFields))
		for i := 0; i < int(nFields); i++ {
			req.Fields[i], err = r.readString()
			if err != nil {
				return collections.FindAndModifyRequest{}, err
			}
		}
	}
	maxScan, err := r.readUvarint()
	if err != nil {
		return collections.FindAndModifyRequest{}, err
	}
	maxResp, err := r.readUvarint()
	if err != nil {
		return collections.FindAndModifyRequest{}, err
	}
	req.MaxScanDocuments = int(maxScan)
	req.MaxResponseBytes = int(maxResp)
	if flags&(1<<6) != 0 {
		req.DocumentID, err = r.readBytes()
		if err != nil {
			return collections.FindAndModifyRequest{}, err
		}
	}
	return req, nil
}

func appendFindAndModifyResult(dst []byte, res collections.FindAndModifyResult) []byte {
	var flags byte
	if res.Found {
		flags |= 1 << 0
	}
	if res.Upserted {
		flags |= 1 << 1
	}
	dst = append(dst, flags)
	dst = appendLenBytes(dst, res.UpsertedID)
	dst = appendLenBytes(dst, res.Document)
	return dst
}

func decodeFindAndModifyResult(raw []byte) (collections.FindAndModifyResult, error) {
	r := tier1Reader{b: raw}
	flags, err := r.readByte()
	if err != nil {
		return collections.FindAndModifyResult{}, err
	}
	upsertedID, err := r.readBytes()
	if err != nil {
		return collections.FindAndModifyResult{}, err
	}
	doc, err := r.readBytes()
	if err != nil {
		return collections.FindAndModifyResult{}, err
	}
	return collections.FindAndModifyResult{
		Found:      flags&(1<<0) != 0,
		Upserted:   flags&(1<<1) != 0,
		UpsertedID: upsertedID,
		Document:   doc,
	}, nil
}

// --- CountDocuments / EstimatedDocumentCount wire payload ---

type countDocumentsWireReq struct {
	EstimatedOnly bool
	Filter        collections.DocumentFilter
	Opts          collections.CountOptions
}

func appendCountDocumentsReq(dst []byte, req countDocumentsWireReq) []byte {
	dst = appendBoolByte(dst, req.EstimatedOnly)
	dst = appendVarintI64(dst, req.Opts.Limit)
	dst = appendVarintU64(dst, uint64(req.Opts.MaxScanDocuments))
	dst = appendDocumentFilter(dst, req.Filter)
	return dst
}

func decodeCountDocumentsReq(raw []byte) (countDocumentsWireReq, error) {
	r := tier1Reader{b: raw}
	est, err := r.readBool()
	if err != nil {
		return countDocumentsWireReq{}, err
	}
	limit, err := r.readVarint()
	if err != nil {
		return countDocumentsWireReq{}, err
	}
	maxScan, err := r.readUvarint()
	if err != nil {
		return countDocumentsWireReq{}, err
	}
	filter, err := r.readDocumentFilter()
	if err != nil {
		return countDocumentsWireReq{}, err
	}
	return countDocumentsWireReq{
		EstimatedOnly: est,
		Filter:        filter,
		Opts:          collections.CountOptions{Limit: limit, MaxScanDocuments: int(maxScan)},
	}, nil
}

func appendCountResult(dst []byte, res collections.CountResult) []byte {
	dst = appendVarintI64(dst, res.Count)
	dst = appendBoolByte(dst, res.Covering)
	dst = appendVarintI64(dst, res.PrimaryDocsRead)
	dst = appendVarintI64(dst, res.IndexEntriesScanned)
	return dst
}

func decodeCountResult(raw []byte) (collections.CountResult, error) {
	r := tier1Reader{b: raw}
	count, err := r.readVarint()
	if err != nil {
		return collections.CountResult{}, err
	}
	covering, err := r.readBool()
	if err != nil {
		return collections.CountResult{}, err
	}
	primaryRead, err := r.readVarint()
	if err != nil {
		return collections.CountResult{}, err
	}
	idxScanned, err := r.readVarint()
	if err != nil {
		return collections.CountResult{}, err
	}
	return collections.CountResult{
		Count:               count,
		Covering:            covering,
		PrimaryDocsRead:     primaryRead,
		IndexEntriesScanned: idxScanned,
	}, nil
}

// --- Distinct wire payload ---

type distinctWireReq struct {
	Field  string
	Filter collections.DocumentFilter
	Opts   collections.DistinctOptions
}

func appendDistinctReq(dst []byte, req distinctWireReq) []byte {
	dst = appendLenString(dst, req.Field)
	dst = appendVarintU64(dst, uint64(req.Opts.Limit))
	dst = appendVarintU64(dst, uint64(req.Opts.MaxScanDocuments))
	dst = appendDocumentFilter(dst, req.Filter)
	return dst
}

func decodeDistinctReq(raw []byte) (distinctWireReq, error) {
	r := tier1Reader{b: raw}
	field, err := r.readString()
	if err != nil {
		return distinctWireReq{}, err
	}
	limit, err := r.readUvarint()
	if err != nil {
		return distinctWireReq{}, err
	}
	maxScan, err := r.readUvarint()
	if err != nil {
		return distinctWireReq{}, err
	}
	filter, err := r.readDocumentFilter()
	if err != nil {
		return distinctWireReq{}, err
	}
	return distinctWireReq{
		Field:  field,
		Filter: filter,
		Opts:   collections.DistinctOptions{Limit: int(limit), MaxScanDocuments: int(maxScan)},
	}, nil
}

func appendDistinctResult(dst []byte, res collections.DistinctResult) []byte {
	dst = appendBoolByte(dst, res.Covering)
	dst = appendVarintI64(dst, res.PrimaryDocsRead)
	dst = appendVarintI64(dst, res.IndexEntriesScanned)
	dst = appendVarintU64(dst, uint64(len(res.Values)))
	for i := range res.Values {
		dst = appendFieldValue(dst, res.Values[i])
	}
	return dst
}

func decodeDistinctResult(raw []byte) (collections.DistinctResult, error) {
	r := tier1Reader{b: raw}
	covering, err := r.readBool()
	if err != nil {
		return collections.DistinctResult{}, err
	}
	primaryRead, err := r.readVarint()
	if err != nil {
		return collections.DistinctResult{}, err
	}
	idxScanned, err := r.readVarint()
	if err != nil {
		return collections.DistinctResult{}, err
	}
	nVals, err := r.readUvarint()
	if err != nil {
		return collections.DistinctResult{}, err
	}
	var vals []collections.FieldValue
	if nVals > 0 {
		vals = make([]collections.FieldValue, int(nVals))
		for i := 0; i < int(nVals); i++ {
			vals[i], err = r.readFieldValue()
			if err != nil {
				return collections.DistinctResult{}, err
			}
		}
	}
	return collections.DistinctResult{
		Values:              vals,
		Covering:            covering,
		PrimaryDocsRead:     primaryRead,
		IndexEntriesScanned: idxScanned,
	}, nil
}

// --- CoveringIndexQuery wire payload ---

func appendAnyIndexScalar(dst []byte, v any) []byte {
	switch tv := v.(type) {
	case nil:
		return appendFieldValue(dst, collections.FieldNull())
	case bool:
		return appendFieldValue(dst, collections.FieldBool(tv))
	case int:
		return appendFieldValue(dst, collections.FieldInt64(int64(tv)))
	case int32:
		return appendFieldValue(dst, collections.FieldInt32(tv))
	case int64:
		return appendFieldValue(dst, collections.FieldInt64(tv))
	case float64:
		return appendFieldValue(dst, collections.FieldFloat64(tv))
	case string:
		return appendFieldValue(dst, collections.FieldString(tv))
	case time.Time:
		return appendFieldValue(dst, collections.FieldDateTime(tv.UTC().UnixMilli()))
	default:
		return appendFieldValue(dst, collections.FieldNull())
	}
}

func appendIndexRangeBound(dst []byte, b collections.IndexRangeBound) []byte {
	var flags byte
	if b.Unbounded {
		flags |= 1 << 0
	}
	if b.Inclusive {
		flags |= 1 << 1
	}
	dst = append(dst, flags)
	if !b.Unbounded {
		dst = appendAnyIndexScalar(dst, b.Value)
	}
	return dst
}

func (r *tier1Reader) readIndexRangeBound() (collections.IndexRangeBound, error) {
	flags, err := r.readByte()
	if err != nil {
		return collections.IndexRangeBound{}, err
	}
	b := collections.IndexRangeBound{
		Unbounded: flags&(1<<0) != 0,
		Inclusive: flags&(1<<1) != 0,
	}
	if !b.Unbounded {
		fv, err := r.readFieldValue()
		if err != nil {
			return collections.IndexRangeBound{}, err
		}
		b.Value = fv.Any()
	}
	return b, nil
}

func appendCoveringIndexQueryReq(dst []byte, req collections.CoveringIndexQueryRequest) []byte {
	dst = appendLenString(dst, req.IndexName)
	dst = appendLenString(dst, string(req.Kind))
	dst = appendVarintU64(dst, uint64(len(req.Prefix)))
	for _, p := range req.Prefix {
		dst = appendAnyIndexScalar(dst, p)
	}
	dst = appendIndexRangeBound(dst, req.Lower)
	dst = appendIndexRangeBound(dst, req.Upper)
	dst = appendVarintI64(dst, int64(req.TargetComponent))
	dst = appendVarintI64(dst, int64(req.GroupByComponents))
	var flags byte
	if req.GroupByComputeMin {
		flags |= 1 << 0
	}
	if req.GroupByComputeMax {
		flags |= 1 << 1
	}
	if req.AllowPartialOrSparse {
		flags |= 1 << 2
	}
	if req.DistinctExcludeMissing {
		flags |= 1 << 3
	}
	dst = append(dst, flags)
	dst = appendVarintI64(dst, int64(req.Limit))
	dst = appendVarintI64(dst, req.MaxScanEntries)
	return dst
}

func decodeCoveringIndexQueryReq(raw []byte) (collections.CoveringIndexQueryRequest, error) {
	r := tier1Reader{b: raw}
	idxName, err := r.readString()
	if err != nil {
		return collections.CoveringIndexQueryRequest{}, err
	}
	kind, err := r.readString()
	if err != nil {
		return collections.CoveringIndexQueryRequest{}, err
	}
	nPrefix, err := r.readUvarint()
	if err != nil {
		return collections.CoveringIndexQueryRequest{}, err
	}
	if nPrefix > 64 {
		return collections.CoveringIndexQueryRequest{}, protocolError(iwire.ErrResourceExhausted, "too many covering prefix components %d", nPrefix)
	}
	var prefix []any
	if nPrefix > 0 {
		prefix = make([]any, int(nPrefix))
		for i := 0; i < int(nPrefix); i++ {
			fv, err := r.readFieldValue()
			if err != nil {
				return collections.CoveringIndexQueryRequest{}, err
			}
			prefix[i] = fv.Any()
		}
	}
	lower, err := r.readIndexRangeBound()
	if err != nil {
		return collections.CoveringIndexQueryRequest{}, err
	}
	upper, err := r.readIndexRangeBound()
	if err != nil {
		return collections.CoveringIndexQueryRequest{}, err
	}
	targetComp, err := r.readVarint()
	if err != nil {
		return collections.CoveringIndexQueryRequest{}, err
	}
	groupComps, err := r.readVarint()
	if err != nil {
		return collections.CoveringIndexQueryRequest{}, err
	}
	flags, err := r.readByte()
	if err != nil {
		return collections.CoveringIndexQueryRequest{}, err
	}
	limit, err := r.readVarint()
	if err != nil {
		return collections.CoveringIndexQueryRequest{}, err
	}
	maxScan, err := r.readVarint()
	if err != nil {
		return collections.CoveringIndexQueryRequest{}, err
	}
	return collections.CoveringIndexQueryRequest{
		IndexName:              idxName,
		Kind:                   collections.CoveringIndexQueryKind(kind),
		Prefix:                 prefix,
		Lower:                  lower,
		Upper:                  upper,
		TargetComponent:        int(targetComp),
		GroupByComponents:      int(groupComps),
		GroupByComputeMin:      flags&(1<<0) != 0,
		GroupByComputeMax:      flags&(1<<1) != 0,
		AllowPartialOrSparse:   flags&(1<<2) != 0,
		DistinctExcludeMissing: flags&(1<<3) != 0,
		Limit:                  int(limit),
		MaxScanEntries:         maxScan,
	}, nil
}

func appendCoveringIndexValue(dst []byte, v collections.CoveringIndexValue) []byte {
	kind := v.Kind
	i64 := v.Int64
	if kind == collections.ProjectedScalarUint64 && v.Uint64 <= math.MaxInt64 {
		// Preserve strict protocol v7 wire compatibility for values <= math.MaxInt64.
		kind = collections.ProjectedScalarInt64
		i64 = int64(v.Uint64)
	}
	dst = append(dst, byte(kind))
	var flags byte
	if v.Bool {
		flags |= 1 << 0
	}
	if v.IsTime {
		flags |= 1 << 1
	}
	if v.IsBSONTimestamp {
		flags |= 1 << 2
	}
	if v.IsObjectID {
		flags |= 1 << 3
	}
	if v.IsDecimal {
		flags |= 1 << 4
	}
	dst = append(dst, flags)
	if kind == collections.ProjectedScalarUint64 {
		dst = appendVarintU64(dst, v.Uint64)
	} else {
		dst = appendVarintI64(dst, i64)
	}
	var fbuf [8]byte
	binary.LittleEndian.PutUint64(fbuf[:], math.Float64bits(v.Float64))
	dst = append(dst, fbuf[:]...)
	dst = appendLenString(dst, v.String)
	dst = appendVarintI64(dst, v.Timestamp)
	dst = appendVarintU64(dst, uint64(v.TimestampT))
	dst = appendVarintU64(dst, uint64(v.TimestampI))
	dst = appendLenString(dst, v.Decimal)
	return dst
}

func (r *tier1Reader) readCoveringIndexValue() (collections.CoveringIndexValue, error) {
	kind, err := r.readByte()
	if err != nil {
		return collections.CoveringIndexValue{}, err
	}
	flags, err := r.readByte()
	if err != nil {
		return collections.CoveringIndexValue{}, err
	}
	var (
		i64 int64
		u64 uint64
	)
	if collections.ProjectedScalarKind(kind) == collections.ProjectedScalarUint64 {
		u64, err = r.readUvarint()
	} else {
		i64, err = r.readVarint()
	}
	if err != nil {
		return collections.CoveringIndexValue{}, err
	}
	fbits, err := r.readU64LE()
	if err != nil {
		return collections.CoveringIndexValue{}, err
	}
	s, err := r.readString()
	if err != nil {
		return collections.CoveringIndexValue{}, err
	}
	ts, err := r.readVarint()
	if err != nil {
		return collections.CoveringIndexValue{}, err
	}
	tsT, err := r.readUvarint()
	if err != nil {
		return collections.CoveringIndexValue{}, err
	}
	tsI, err := r.readUvarint()
	if err != nil {
		return collections.CoveringIndexValue{}, err
	}
	dec, err := r.readString()
	if err != nil {
		return collections.CoveringIndexValue{}, err
	}
	return collections.CoveringIndexValue{
		Kind:            collections.ProjectedScalarKind(kind),
		Bool:            flags&(1<<0) != 0,
		IsTime:          flags&(1<<1) != 0,
		IsBSONTimestamp: flags&(1<<2) != 0,
		IsObjectID:      flags&(1<<3) != 0,
		IsDecimal:       flags&(1<<4) != 0,
		Int64:           i64,
		Uint64:          u64,
		Float64:         math.Float64frombits(fbits),
		String:          s,
		Timestamp:       ts,
		TimestampT:      uint32(tsT),
		TimestampI:      uint32(tsI),
		Decimal:         dec,
	}, nil
}

func appendCoveringIndexQueryResult(dst []byte, res collections.CoveringIndexQueryResult) []byte {
	dst = appendVarintI64(dst, res.Count)
	dst = appendBoolByte(dst, res.HasScalar)
	if res.HasScalar {
		dst = appendCoveringIndexValue(dst, res.Scalar)
	}
	dst = appendVarintU64(dst, uint64(len(res.DistinctValues)))
	for i := range res.DistinctValues {
		dst = appendCoveringIndexValue(dst, res.DistinctValues[i])
	}
	dst = appendVarintU64(dst, uint64(len(res.Groups)))
	for i := range res.Groups {
		g := &res.Groups[i]
		dst = appendVarintU64(dst, uint64(len(g.Keys)))
		for j := range g.Keys {
			dst = appendCoveringIndexValue(dst, g.Keys[j])
		}
		dst = appendVarintI64(dst, g.Count)
		var gflags byte
		if g.HasMin {
			gflags |= 1 << 0
		}
		if g.HasMax {
			gflags |= 1 << 1
		}
		dst = append(dst, gflags)
		if g.HasMin {
			dst = appendCoveringIndexValue(dst, g.Min)
		}
		if g.HasMax {
			dst = appendCoveringIndexValue(dst, g.Max)
		}
	}
	dst = appendVarintI64(dst, res.Diagnostics.PrimaryDocsRead)
	dst = appendVarintI64(dst, res.Diagnostics.IndexEntriesScanned)
	return dst
}

func decodeCoveringIndexQueryResult(raw []byte) (collections.CoveringIndexQueryResult, error) {
	r := tier1Reader{b: raw}
	count, err := r.readVarint()
	if err != nil {
		return collections.CoveringIndexQueryResult{}, err
	}
	hasScalar, err := r.readBool()
	if err != nil {
		return collections.CoveringIndexQueryResult{}, err
	}
	res := collections.CoveringIndexQueryResult{Count: count, HasScalar: hasScalar}
	if hasScalar {
		res.Scalar, err = r.readCoveringIndexValue()
		if err != nil {
			return collections.CoveringIndexQueryResult{}, err
		}
	}
	nDist, err := r.readUvarint()
	if err != nil {
		return collections.CoveringIndexQueryResult{}, err
	}
	if nDist > 0 {
		res.DistinctValues = make([]collections.CoveringIndexValue, int(nDist))
		for i := 0; i < int(nDist); i++ {
			res.DistinctValues[i], err = r.readCoveringIndexValue()
			if err != nil {
				return collections.CoveringIndexQueryResult{}, err
			}
		}
	}
	nGroups, err := r.readUvarint()
	if err != nil {
		return collections.CoveringIndexQueryResult{}, err
	}
	if nGroups > 0 {
		res.Groups = make([]collections.CoveringIndexGroup, int(nGroups))
		for i := 0; i < int(nGroups); i++ {
			nKeys, err := r.readUvarint()
			if err != nil {
				return collections.CoveringIndexQueryResult{}, err
			}
			keys := make([]collections.CoveringIndexValue, int(nKeys))
			for j := 0; j < int(nKeys); j++ {
				keys[j], err = r.readCoveringIndexValue()
				if err != nil {
					return collections.CoveringIndexQueryResult{}, err
				}
			}
			gCount, err := r.readVarint()
			if err != nil {
				return collections.CoveringIndexQueryResult{}, err
			}
			gflags, err := r.readByte()
			if err != nil {
				return collections.CoveringIndexQueryResult{}, err
			}
			g := collections.CoveringIndexGroup{
				Keys:   keys,
				Count:  gCount,
				HasMin: gflags&(1<<0) != 0,
				HasMax: gflags&(1<<1) != 0,
			}
			if g.HasMin {
				g.Min, err = r.readCoveringIndexValue()
				if err != nil {
					return collections.CoveringIndexQueryResult{}, err
				}
			}
			if g.HasMax {
				g.Max, err = r.readCoveringIndexValue()
				if err != nil {
					return collections.CoveringIndexQueryResult{}, err
				}
			}
			res.Groups[i] = g
		}
	}
	res.Diagnostics.PrimaryDocsRead, err = r.readVarint()
	if err != nil {
		return collections.CoveringIndexQueryResult{}, err
	}
	res.Diagnostics.IndexEntriesScanned, err = r.readVarint()
	if err != nil {
		return collections.CoveringIndexQueryResult{}, err
	}
	return res, nil
}

// --- EndRetrySessions wire payload ---

func appendEndRetrySessionsReq(dst []byte, uuids [][16]byte) []byte {
	dst = appendVarintU64(dst, uint64(len(uuids)))
	for i := range uuids {
		dst = append(dst, uuids[i][:]...)
	}
	return dst
}

func decodeEndRetrySessionsReq(raw []byte) ([][16]byte, error) {
	r := tier1Reader{b: raw}
	n, err := r.readUvarint()
	if err != nil {
		return nil, err
	}
	if n > 4096 {
		return nil, protocolError(iwire.ErrResourceExhausted, "too many retry sessions %d", n)
	}
	if uint64(len(r.b)-r.off) < n*16 {
		return nil, protocolError(iwire.ErrMalformedFrame, "truncated retry session UUID list")
	}
	out := make([][16]byte, int(n))
	for i := 0; i < int(n); i++ {
		copy(out[i][:], r.b[r.off:r.off+16])
		r.off += 16
	}
	return out, nil
}

// --- OpenScanFilter wire payload ---

func appendScanFilterReq(dst []byte, filter collections.DocumentFilter, limit int) []byte {
	dst = appendDocumentFilter(dst, filter)
	dst = appendVarintU64(dst, uint64(limit))
	return dst
}

func decodeScanFilterReq(raw []byte) (collections.DocumentFilter, int, error) {
	r := tier1Reader{b: raw}
	filter, err := r.readDocumentFilter()
	if err != nil {
		return collections.DocumentFilter{}, 0, err
	}
	limitU64, err := r.readUvarint()
	if err != nil {
		return collections.DocumentFilter{}, 0, err
	}
	if limitU64 > uint64(maxInt) {
		return collections.DocumentFilter{}, 0, protocolError(iwire.ErrInvalidCommand, "scan filter limit %d overflows int", limitU64)
	}
	if r.off != len(r.b) {
		return collections.DocumentFilter{}, 0, protocolError(iwire.ErrMalformedFrame, "trailing %d bytes in scan filter payload", len(r.b)-r.off)
	}
	return filter, int(limitU64), nil
}
