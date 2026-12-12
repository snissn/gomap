package commitlog

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"sync"

	"github.com/minio/minlz"
	"github.com/snissn/compress/zstd"
)

const (
	collectionBatchBSONColumnarInnerVersion = uint16(1)
	collectionBatchBSONColumnarMaxFields    = 256
	collectionBatchBSONColumnarMaxColCap    = 4 << 20
	collectionBatchBSONColumnarMaxBodyCap   = 16 << 20
	collectionBatchColumnarZstdWindowSize   = 32 << 10
)

// Columnar fields are contiguous per column (~15-60 KiB each), so a 32 KiB
// window fits inside L1/L2 cache across concurrent producers and yields both
// faster Zstd encoding and ~15-17% smaller WAL output than a 512 KiB window.
var collectionBatchColumnarZstdEncPool = sync.Pool{
	New: func() any {
		enc, _ := zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderCRC(false),
			zstd.WithWindowSize(collectionBatchColumnarZstdWindowSize),
		)
		return enc
	},
}

type bsonColumnarFieldSpec struct {
	typ      byte
	width    int8   // >= 0 for fixed-width types, -1 for varlen types
	hdrByte8 byte   // 9th byte of hdr when hdrLen == 9 (e.g. 0x02 + "idx_f03\x00")
	firstLen int    // approximate per-doc encoded bytes from doc0 for pre-sizing
	hdrLen   int    // len(hdr) == 1 + len(key)
	hdrLo    uint64 // little-endian first min(8, hdrLen) bytes of hdr
	hdrMask  uint64 // bitmask covering hdrLen bytes when hdrLen <= 8
	hdr      []byte // [typ, key..., 0x00] slice into doc0
	key      []byte // includes trailing 0x00 terminator during encode
}

func makeBSONColumnarFieldSpec(typ byte, width int8, firstLen int, hdr []byte) bsonColumnarFieldSpec {
	sp := bsonColumnarFieldSpec{
		typ:      typ,
		width:    width,
		firstLen: firstLen,
		hdrLen:   len(hdr),
		hdr:      hdr,
		key:      hdr[1:],
	}
	if len(hdr) >= 8 {
		sp.hdrLo = binary.LittleEndian.Uint64(hdr[:8])
		sp.hdrMask = ^uint64(0)
		if len(hdr) == 9 {
			sp.hdrByte8 = hdr[8]
		}
	} else {
		var tmp [8]byte
		copy(tmp[:], hdr)
		sp.hdrLo = binary.LittleEndian.Uint64(tmp[:])
		sp.hdrMask = (uint64(1) << (uint(len(hdr)) * 8)) - 1
	}
	return sp
}

type bsonColumnarEncodeScratch struct {
	specs  []bsonColumnarFieldSpec
	cols   [][]byte
	idsCol []byte
	body   []byte
}

var bsonColumnarScratchPool = sync.Pool{
	New: func() any {
		return &bsonColumnarEncodeScratch{
			specs:  make([]bsonColumnarFieldSpec, 0, 64),
			cols:   make([][]byte, 0, 64),
			idsCol: make([]byte, 0, 64<<10),
			body:   make([]byte, 0, 256<<10),
		}
	},
}

func acquireBSONColumnarScratch() *bsonColumnarEncodeScratch {
	return bsonColumnarScratchPool.Get().(*bsonColumnarEncodeScratch)
}

func releaseBSONColumnarScratch(s *bsonColumnarEncodeScratch) {
	if s == nil {
		return
	}
	clear(s.specs)
	s.specs = s.specs[:0]
	for i := range s.cols {
		if cap(s.cols[i]) > collectionBatchBSONColumnarMaxColCap {
			s.cols[i] = nil
		} else {
			s.cols[i] = s.cols[i][:0]
		}
	}
	if cap(s.idsCol) > collectionBatchBSONColumnarMaxColCap {
		s.idsCol = nil
	} else {
		s.idsCol = s.idsCol[:0]
	}
	if cap(s.body) > collectionBatchBSONColumnarMaxBodyCap {
		s.body = nil
	} else {
		s.body = s.body[:0]
	}
	bsonColumnarScratchPool.Put(s)
}

// bsonColumnarFixedWidth returns the byte width of supported fixed-width BSON
// types, or -1 for variable-length / unsupported types.
func bsonColumnarFixedWidth(typ byte) int {
	switch typ {
	case 0x01, 0x09, 0x11, 0x12: // double, datetime, timestamp, int64
		return 8
	case 0x07: // ObjectID
		return 12
	case 0x08: // boolean
		return 1
	case 0x0A: // null
		return 0
	case 0x10: // int32
		return 4
	case 0x13: // decimal128
		return 16
	default:
		return -1
	}
}

func bsonColumnarTypeSupported(typ byte) bool {
	return typ == 0x02 || typ == 0x03 || typ == 0x04 || typ == 0x05 || bsonColumnarFixedWidth(typ) >= 0
}

// parseBSONColumnarSchema inspects doc0 and extracts its field specs if doc0 is
// a valid flat BSON document containing only supported field types.
func parseBSONColumnarSchema(doc0 []byte, dst []bsonColumnarFieldSpec) ([]bsonColumnarFieldSpec, bool) {
	n := len(doc0)
	if n < 5 || doc0[n-1] != 0 {
		return nil, false
	}
	if int(binary.LittleEndian.Uint32(doc0[0:4])) != n {
		return nil, false
	}
	specs := dst[:0]
	pos := 4
	end := n - 1
	for pos < end {
		typPos := pos
		typ := doc0[pos]
		pos++
		if !bsonColumnarTypeSupported(typ) {
			return nil, false
		}
		z := bytes.IndexByte(doc0[pos:end], 0)
		if z <= 0 || z > 65535 {
			return nil, false
		}
		pos += z + 1
		hdr := doc0[typPos:pos]
		if len(specs) >= collectionBatchBSONColumnarMaxFields {
			return nil, false
		}
		if w := bsonColumnarFixedWidth(typ); w >= 0 {
			if pos+w > end {
				return nil, false
			}
			specs = append(specs, makeBSONColumnarFieldSpec(typ, int8(w), w, hdr))
			pos += w
			continue
		}
		switch typ {
		case 0x02: // UTF-8 string: uint32 len (includes trailing NUL) + bytes
			if pos+4 > end {
				return nil, false
			}
			l := int(binary.LittleEndian.Uint32(doc0[pos : pos+4]))
			if l < 1 || pos+4+l > end || doc0[pos+4+l-1] != 0 {
				return nil, false
			}
			specs = append(specs, makeBSONColumnarFieldSpec(typ, -1, l+2, hdr))
			pos += 4 + l
		case 0x03, 0x04: // Embedded document / Array: uint32 totalLen (includes 4B len + trailing NUL)
			if pos+5 > end {
				return nil, false
			}
			l := int(binary.LittleEndian.Uint32(doc0[pos : pos+4]))
			if l < 5 || pos+l > end || doc0[pos+l-1] != 0 {
				return nil, false
			}
			specs = append(specs, makeBSONColumnarFieldSpec(typ, -1, l-2, hdr))
			pos += l
		case 0x05: // Binary: uint32 len + uint8 subtype + bytes
			if pos+5 > end {
				return nil, false
			}
			l := int(binary.LittleEndian.Uint32(doc0[pos : pos+4]))
			if l < 0 || pos+5+l > end {
				return nil, false
			}
			specs = append(specs, makeBSONColumnarFieldSpec(typ, -1, l+3, hdr))
			pos += 5 + l
		default:
			return nil, false
		}
	}
	if pos != end || len(specs) == 0 {
		return nil, false
	}
	return specs, true
}

func buildBSONColumnarBody(s *bsonColumnarEncodeScratch, collection string, ordered []CollectionDocument, rawTotal int) ([]byte, bool) {
	if len(ordered) < 2 || len(collection) == 0 {
		return nil, false
	}
	// Fast O(1) rejection for JSON, template-v1, and arbitrary non-BSON blobs.
	doc0 := ordered[0].Document
	if len(doc0) < 5 || doc0[len(doc0)-1] != 0 || int(binary.LittleEndian.Uint32(doc0[0:4])) != len(doc0) {
		return nil, false
	}

	specs, ok := parseBSONColumnarSchema(doc0, s.specs)
	if !ok {
		return nil, false
	}
	s.specs = specs
	ncols := len(specs)
	if cap(s.cols) < ncols {
		s.cols = make([][]byte, ncols)
	} else {
		s.cols = s.cols[:ncols]
	}
	extractSlice := func(dst *bsonColumnarEncodeScratch, slice []CollectionDocument, budget int) bool {
		if cap(dst.cols) < ncols {
			dst.cols = make([][]byte, ncols)
		} else {
			dst.cols = dst.cols[:ncols]
		}
		preallocBudget := budget
		cols := dst.cols
		nSlice := len(slice)
		for c := 0; c < ncols; c++ {
			est := 0
			if fl := specs[c].firstLen; fl > 0 && preallocBudget > 0 {
				if nSlice > preallocBudget/fl {
					est = preallocBudget
				} else {
					est = nSlice * fl
				}
				if est > collectionBatchBSONColumnarMaxColCap {
					est = collectionBatchBSONColumnarMaxColCap
				}
			}
			if cap(cols[c]) < est {
				cols[c] = make([]byte, 0, est)
				preallocBudget -= est
			} else {
				cols[c] = cols[c][:0]
			}
		}
		estIDs := 0
		if idUnit := len(slice[0].ID) + 2; idUnit > 0 && preallocBudget > 0 {
			if nSlice > preallocBudget/idUnit {
				estIDs = preallocBudget
			} else {
				estIDs = nSlice * idUnit
			}
			if estIDs > collectionBatchBSONColumnarMaxColCap {
				estIDs = collectionBatchBSONColumnarMaxColCap
			}
		}
		idsCol := dst.idsCol
		if cap(idsCol) < estIDs {
			idsCol = make([]byte, 0, estIDs)
		} else {
			idsCol = idsCol[:0]
		}

		for i := range slice {
			doc := slice[i]
			idLen := len(doc.ID)
			if idLen < 128 {
				idsCol = append(idsCol, byte(idLen))
			} else {
				idsCol = binary.AppendUvarint(idsCol, uint64(idLen))
			}
			idsCol = append(idsCol, doc.ID...)

			b := doc.Document
			bn := len(b)
			if bn < 5 || b[bn-1] != 0 || int(binary.LittleEndian.Uint32(b[0:4])) != bn {
				dst.idsCol = idsCol
				return false
			}
			p := 4
			e := bn - 1
			for c := 0; c < ncols; c++ {
				sp := &specs[c]
				hl := sp.hdrLen
				if p+hl > e {
					dst.idsCol = idsCol
					return false
				}
				if hl == 9 {
					if binary.LittleEndian.Uint64(b[p:p+8]) != sp.hdrLo || b[p+8] != sp.hdrByte8 {
						dst.idsCol = idsCol
						return false
					}
				} else if hl <= 8 && p+8 <= e {
					if (binary.LittleEndian.Uint64(b[p:p+8]) & sp.hdrMask) != sp.hdrLo {
						dst.idsCol = idsCol
						return false
					}
				} else if string(b[p:p+hl]) != string(sp.hdr) {
					dst.idsCol = idsCol
					return false
				}
				p += hl
				if sp.width >= 0 {
					w := int(sp.width)
					if p+w > e {
						dst.idsCol = idsCol
						return false
					}
					if w > 0 {
						col := cols[c]
						cl := len(col)
						if cl+w <= cap(col) {
							col = col[:cl+w]
							if w == 8 {
								binary.LittleEndian.PutUint64(col[cl:cl+8], binary.LittleEndian.Uint64(b[p:p+8]))
							} else if w == 1 {
								col[cl] = b[p]
							} else if w == 4 {
								binary.LittleEndian.PutUint32(col[cl:cl+4], binary.LittleEndian.Uint32(b[p:p+4]))
							} else {
								copy(col[cl:], b[p:p+w])
							}
							cols[c] = col
						} else {
							cols[c] = append(col, b[p:p+w]...)
						}
						p += w
					}
					continue
				}
				switch sp.typ {
				case 0x02:
					if p+4 > e {
						dst.idsCol = idsCol
						return false
					}
					l := int(binary.LittleEndian.Uint32(b[p : p+4]))
					if l < 1 || p+4+l > e || b[p+4+l-1] != 0 {
						dst.idsCol = idsCol
						return false
					}
					col := cols[c]
					if l < 128 && len(col)+1+l <= cap(col) {
						cl := len(col)
						col = col[:cl+1+l]
						col[cl] = byte(l)
						src := b[p+4 : p+4+l]
						dstVal := col[cl+1:]
						if l >= 8 && l <= 16 {
							binary.LittleEndian.PutUint64(dstVal[:8], binary.LittleEndian.Uint64(src[:8]))
							binary.LittleEndian.PutUint64(dstVal[l-8:l], binary.LittleEndian.Uint64(src[l-8:l]))
						} else {
							copy(dstVal, src)
						}
						cols[c] = col
					} else {
						if l < 128 {
							col = append(col, byte(l))
						} else {
							col = binary.AppendUvarint(col, uint64(l))
						}
						cols[c] = append(col, b[p+4:p+4+l]...)
					}
					p += 4 + l
				case 0x03, 0x04:
					if p+5 > e {
						dst.idsCol = idsCol
						return false
					}
					l := int(binary.LittleEndian.Uint32(b[p : p+4]))
					if l < 5 || p+l > e || b[p+l-1] != 0 {
						dst.idsCol = idsCol
						return false
					}
					col := cols[c]
					if l < 128 {
						col = append(col, byte(l))
					} else {
						col = binary.AppendUvarint(col, uint64(l))
					}
					cols[c] = append(col, b[p+4:p+l]...)
					p += l
				case 0x05:
					if p+5 > e {
						dst.idsCol = idsCol
						return false
					}
					l := int(binary.LittleEndian.Uint32(b[p : p+4]))
					if l < 0 || p+5+l > e {
						dst.idsCol = idsCol
						return false
					}
					col := cols[c]
					if l < 128 {
						col = append(col, byte(l))
					} else {
						col = binary.AppendUvarint(col, uint64(l))
					}
					cols[c] = append(col, b[p+4:p+5+l]...)
					p += 5 + l
				default:
					dst.idsCol = idsCol
					return false
				}
			}
			if p != e {
				dst.idsCol = idsCol
				return false
			}
		}
		dst.idsCol = idsCol
		return true
	}

	var s2 *bsonColumnarEncodeScratch
	if len(ordered) >= 512 && runtime.GOMAXPROCS(0) > 1 {
		s2 = acquireBSONColumnarScratch()
		defer releaseBSONColumnarScratch(s2)
		mid := len(ordered) / 2
		halfBudget := rawTotal / 2
		var rightOK bool
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			rightOK = extractSlice(s2, ordered[mid:], rawTotal-halfBudget)
		}()
		leftOK := extractSlice(s, ordered[:mid], halfBudget)
		wg.Wait()
		if !leftOK || !rightOK {
			return nil, false
		}
	} else {
		if !extractSlice(s, ordered, rawTotal) {
			return nil, false
		}
	}

	// Compute exact columnar body size and assemble into s.body.
	bodyLen := 2 + 4 + 4 + 2 + len(collection) + len(s.idsCol)
	if s2 != nil {
		bodyLen += len(s2.idsCol)
	}
	for c := 0; c < ncols; c++ {
		keyLen := len(specs[c].key) - 1 // exclude trailing NUL
		bodyLen += 1 + 2 + keyLen + len(s.cols[c])
		if s2 != nil {
			bodyLen += len(s2.cols[c])
		}
	}
	if uint64(bodyLen) > collectionBatchS2MaxDecodedBytes {
		return nil, false
	}
	if cap(s.body) < bodyLen {
		s.body = make([]byte, bodyLen)
	} else {
		s.body = s.body[:bodyLen]
	}
	off := 0
	binary.LittleEndian.PutUint16(s.body[off:off+2], collectionBatchBSONColumnarInnerVersion)
	off += 2
	binary.LittleEndian.PutUint32(s.body[off:off+4], uint32(len(collection)))
	off += 4
	binary.LittleEndian.PutUint32(s.body[off:off+4], uint32(len(ordered)))
	off += 4
	binary.LittleEndian.PutUint16(s.body[off:off+2], uint16(ncols))
	off += 2
	off += copy(s.body[off:], collection)
	for c := 0; c < ncols; c++ {
		s.body[off] = specs[c].typ
		off++
		keyNoNul := specs[c].key[:len(specs[c].key)-1]
		binary.LittleEndian.PutUint16(s.body[off:off+2], uint16(len(keyNoNul)))
		off += 2
		off += copy(s.body[off:], keyNoNul)
	}
	off += copy(s.body[off:], s.idsCol)
	if s2 != nil {
		off += copy(s.body[off:], s2.idsCol)
	}
	for c := 0; c < ncols; c++ {
		off += copy(s.body[off:], s.cols[c])
		if s2 != nil {
			off += copy(s.body[off:], s2.cols[c])
		}
	}

	return s.body, true
}

// tryEncodeCollectionInsertBatchBSONColumnarMinLZTo attempts to encode a
// uniform-schema BSON insert batch using payload version 7 (lossless
// BSON-columnar layout + MinLZ LevelFastestSIMD).
func tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(dst []byte, collection string, ordered []CollectionDocument, rawTotal int) ([]byte, bool) {
	s := acquireBSONColumnarScratch()
	defer releaseBSONColumnarScratch(s)
	body, ok := buildBSONColumnarBody(s, collection, ordered, rawTotal)
	if !ok || len(body) > minlz.MaxBlockSize {
		return nil, false
	}
	bodyLen := len(body)
	maxComp := minlz.MaxEncodedLen(bodyLen)
	if maxComp < 0 {
		return nil, false
	}
	if cap(dst) >= collectionBatchS2HeaderSize+maxComp {
		compDst := dst[collectionBatchS2HeaderSize : collectionBatchS2HeaderSize+maxComp]
		comp, err := minlz.Encode(compDst, body, minlz.LevelFastestSIMD)
		if err != nil || len(comp) == 0 {
			return nil, false
		}
		outLen := collectionBatchS2HeaderSize + len(comp)
		if outLen <= rawTotal-rawTotal/8 {
			out := dst[:outLen]
			if &comp[0] != &out[collectionBatchS2HeaderSize] {
				copy(out[collectionBatchS2HeaderSize:], comp)
			}
			binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionBSONColumnarMinLZ)
			binary.LittleEndian.PutUint32(out[2:6], uint32(bodyLen))
			return out, true
		}
		return nil, false
	}
	compBuf := acquireCollectionBatchScratch(&collectionBatchCompScratchPool, maxComp)
	defer releaseCollectionBatchScratch(&collectionBatchCompScratchPool, compBuf)
	comp, err := minlz.Encode((*compBuf)[:maxComp], body, minlz.LevelFastestSIMD)
	if err != nil || len(comp) == 0 {
		return nil, false
	}
	outLen := collectionBatchS2HeaderSize + len(comp)
	if outLen <= rawTotal-rawTotal/8 {
		var out []byte
		if cap(dst) >= outLen {
			out = dst[:outLen]
		} else {
			out = make([]byte, outLen)
		}
		binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionBSONColumnarMinLZ)
		binary.LittleEndian.PutUint32(out[2:6], uint32(bodyLen))
		copy(out[collectionBatchS2HeaderSize:], comp)
		return out, true
	}
	return nil, false
}

// tryEncodeCollectionInsertBatchBSONColumnarZstdTo attempts to encode a
// uniform-schema BSON insert batch using payload version 6 (lossless
// BSON-columnar layout + pooled 32 KiB Zstd SpeedFastest).
func tryEncodeCollectionInsertBatchBSONColumnarZstdTo(dst []byte, collection string, ordered []CollectionDocument, rawTotal int) ([]byte, bool) {
	s := acquireBSONColumnarScratch()
	defer releaseBSONColumnarScratch(s)
	body, ok := buildBSONColumnarBody(s, collection, ordered, rawTotal)
	if !ok {
		return nil, false
	}
	bodyLen := len(body)

	enc, _ := collectionBatchColumnarZstdEncPool.Get().(*zstd.Encoder)
	if enc == nil {
		return nil, false
	}
	defer collectionBatchColumnarZstdEncPool.Put(enc)

	if cap(dst) >= collectionBatchS2HeaderSize+bodyLen {
		out := dst[:collectionBatchS2HeaderSize]
		out = enc.EncodeAll(body, out)
		if len(out) <= rawTotal-rawTotal/8 {
			binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionBSONColumnarZstd)
			binary.LittleEndian.PutUint32(out[2:6], uint32(bodyLen))
			return out, true
		}
		return nil, false
	}

	compBuf := acquireCollectionBatchScratch(&collectionBatchCompScratchPool, bodyLen)
	defer releaseCollectionBatchScratch(&collectionBatchCompScratchPool, compBuf)
	comp := enc.EncodeAll(body, (*compBuf)[:0])
	*compBuf = comp

	outLen := collectionBatchS2HeaderSize + len(comp)
	if outLen <= rawTotal-rawTotal/8 {
		var out []byte
		if cap(dst) >= outLen {
			out = dst[:outLen]
		} else {
			out = make([]byte, outLen)
		}
		binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionBSONColumnarZstd)
		binary.LittleEndian.PutUint32(out[2:6], uint32(bodyLen))
		copy(out[collectionBatchS2HeaderSize:], comp)
		return out, true
	}
	return nil, false
}

// decodeCollectionInsertBatchBSONColumnarToRaw decodes a decompressed version-6
// columnar body back into an exact canonical version-1 CollectionInsertBatchByID
// payload inside a pooled collectionBatchRawScratchPool buffer.
func decodeCollectionInsertBatchBSONColumnarToRaw(colBody []byte) (raw []byte, scratch *[]byte, err error) {
	if len(colBody) < 12 {
		return nil, nil, ErrCorrupt
	}
	off := 0
	innerVer := binary.LittleEndian.Uint16(colBody[off : off+2])
	off += 2
	if innerVer != collectionBatchBSONColumnarInnerVersion {
		return nil, nil, ErrCorrupt
	}
	colLen := binary.LittleEndian.Uint32(colBody[off : off+4])
	off += 4
	docCountU32 := binary.LittleEndian.Uint32(colBody[off : off+4])
	off += 4
	fieldCountU16 := binary.LittleEndian.Uint16(colBody[off : off+2])
	off += 2
	if colLen == 0 || docCountU32 < 2 || fieldCountU16 == 0 || int(fieldCountU16) > collectionBatchBSONColumnarMaxFields {
		return nil, nil, ErrCorrupt
	}
	if uint64(colLen) > uint64(len(colBody)-off) {
		return nil, nil, ErrCorrupt
	}
	collection := colBody[off : off+int(colLen)]
	off += int(colLen)

	docCount, err := commandPayloadCountToInt(docCountU32)
	if err != nil {
		return nil, nil, err
	}
	ncols := int(fieldCountU16)

	type decodeField struct {
		typ   byte
		key   []byte // excludes NUL
		width int    // >=0 for fixed-width, -1 for varlen
	}
	fields := make([]decodeField, ncols)
	fixedPerDocBase := uint64(5) // 4B doc length + 1B trailing NUL
	for c := 0; c < ncols; c++ {
		if off+3 > len(colBody) {
			return nil, nil, ErrCorrupt
		}
		typ := colBody[off]
		off++
		if !bsonColumnarTypeSupported(typ) {
			return nil, nil, ErrCorrupt
		}
		keyLen := int(binary.LittleEndian.Uint16(colBody[off : off+2]))
		off += 2
		if keyLen == 0 || off+keyLen > len(colBody) {
			return nil, nil, ErrCorrupt
		}
		key := colBody[off : off+keyLen]
		if bytes.IndexByte(key, 0) >= 0 {
			return nil, nil, ErrCorrupt
		}
		off += keyLen
		w := bsonColumnarFixedWidth(typ)
		fields[c] = decodeField{typ: typ, key: key, width: w}
		fixedPerDocBase += uint64(1 + keyLen + 1)
		if w >= 0 {
			fixedPerDocBase += uint64(w)
		}
	}

	// Bound docCount against remaining columnar bytes and the 128 MiB decoded
	// raw payload limit BEFORE allocating per-document slices (fail-closed
	// against inflated DocumentCount headers in corrupt frames).
	minPerDocColBytes := uint64(2) // >=1B ID uvarint + >=1B non-empty ID
	for c := 0; c < ncols; c++ {
		if fields[c].width >= 0 {
			minPerDocColBytes += uint64(fields[c].width)
		} else {
			minPerDocColBytes += 1
		}
	}
	if uint64(docCount) > uint64(len(colBody)-off)/minPerDocColBytes {
		return nil, nil, ErrCorrupt
	}
	var totalRaw uint64 = uint64(10 + len(collection))
	minPerDocRaw := uint64(8) + 1 + fixedPerDocBase
	if totalRaw > collectionBatchS2MaxDecodedBytes || uint64(docCount) > (collectionBatchS2MaxDecodedBytes-totalRaw)/minPerDocRaw {
		return nil, nil, ErrRecordTooLarge
	}

	// Parse IDs column and compute exact per-document sizes.
	ids := make([][]byte, docCount)
	docSizes := make([]uint64, docCount)
	for i := 0; i < docCount; i++ {
		idLen, n := binary.Uvarint(colBody[off:])
		if n <= 0 || idLen == 0 || idLen > uint64(len(colBody)-off-n) {
			return nil, nil, ErrCorrupt
		}
		off += n
		ids[i] = colBody[off : off+int(idLen)]
		off += int(idLen)
		docSizes[i] = fixedPerDocBase
		extra := uint64(8) + idLen
		if extra > collectionBatchS2MaxDecodedBytes-totalRaw {
			return nil, nil, ErrRecordTooLarge
		}
		totalRaw += extra
	}

	// Record start offset of each column and validate exact column bounds.
	colStarts := make([]int, ncols)
	for c := 0; c < ncols; c++ {
		colStarts[c] = off
		f := fields[c]
		if f.width >= 0 {
			need := uint64(docCount) * uint64(f.width)
			if need > uint64(len(colBody)-off) {
				return nil, nil, ErrCorrupt
			}
			off += int(need)
			continue
		}
		switch f.typ {
		case 0x02: // string: uvarint(l) + bytes[l], BSON adds 4B len + l
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 || l < 1 || l > uint64(len(colBody)-off-n) {
					return nil, nil, ErrCorrupt
				}
				off += n
				if colBody[off+int(l)-1] != 0 {
					return nil, nil, ErrCorrupt
				}
				off += int(l)
				add := uint64(4) + l
				if add > collectionBatchS2MaxDecodedBytes-docSizes[i] {
					return nil, nil, ErrRecordTooLarge
				}
				docSizes[i] += add
			}
		case 0x03, 0x04: // embedded doc/array: uvarint(l>=5) + bytes[l-4], BSON total len is l
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 || l < 5 {
					return nil, nil, ErrCorrupt
				}
				bodyBytes := l - 4
				if bodyBytes > uint64(len(colBody)-off-n) {
					return nil, nil, ErrCorrupt
				}
				off += n
				if colBody[off+int(bodyBytes)-1] != 0 {
					return nil, nil, ErrCorrupt
				}
				off += int(bodyBytes)
				if l > collectionBatchS2MaxDecodedBytes-docSizes[i] {
					return nil, nil, ErrRecordTooLarge
				}
				docSizes[i] += l
			}
		case 0x05: // binary: uvarint(l) + subtype(1) + bytes[l], BSON adds 4B len + 1B subtype + l
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 {
					return nil, nil, ErrCorrupt
				}
				rem := uint64(len(colBody) - off - n)
				if rem < 1 || l > rem-1 {
					return nil, nil, ErrCorrupt
				}
				off += n + 1 + int(l)
				add := uint64(5) + l
				if add > collectionBatchS2MaxDecodedBytes-docSizes[i] {
					return nil, nil, ErrRecordTooLarge
				}
				docSizes[i] += add
			}
		default:
			return nil, nil, ErrCorrupt
		}
	}
	if off != len(colBody) {
		return nil, nil, ErrCorrupt
	}

	for i := 0; i < docCount; i++ {
		if docSizes[i] > uint64(int32(^uint32(0)>>1)) || docSizes[i] > collectionBatchS2MaxDecodedBytes-totalRaw {
			return nil, nil, ErrRecordTooLarge
		}
		totalRaw += docSizes[i]
	}

	scratch = acquireCollectionBatchScratch(&collectionBatchRawScratchPool, int(totalRaw))
	out := (*scratch)[:int(totalRaw)]
	outOff := encodeCollectionBatchHeader(out, string(collection), docCount)

	// Maintain per-column read cursors and reconstruct each doc in exact BSON format.
	colCursors := colStarts
	for i := 0; i < docCount; i++ {
		id := ids[i]
		dSize := int(docSizes[i])
		binary.LittleEndian.PutUint32(out[outOff:outOff+4], uint32(len(id)))
		binary.LittleEndian.PutUint32(out[outOff+4:outOff+8], uint32(dSize))
		outOff += 8
		outOff += copy(out[outOff:], id)

		docStart := outOff
		binary.LittleEndian.PutUint32(out[outOff:outOff+4], uint32(dSize))
		outOff += 4
		for c := 0; c < ncols; c++ {
			f := fields[c]
			out[outOff] = f.typ
			outOff++
			outOff += copy(out[outOff:], f.key)
			out[outOff] = 0
			outOff++
			if f.width >= 0 {
				if f.width > 0 {
					cur := colCursors[c]
					outOff += copy(out[outOff:], colBody[cur:cur+f.width])
					colCursors[c] = cur + f.width
				}
				continue
			}
			cur := colCursors[c]
			switch f.typ {
			case 0x02:
				l, n := binary.Uvarint(colBody[cur:])
				cur += n
				binary.LittleEndian.PutUint32(out[outOff:outOff+4], uint32(l))
				outOff += 4
				outOff += copy(out[outOff:], colBody[cur:cur+int(l)])
				colCursors[c] = cur + int(l)
			case 0x03, 0x04:
				l, n := binary.Uvarint(colBody[cur:])
				cur += n
				binary.LittleEndian.PutUint32(out[outOff:outOff+4], uint32(l))
				outOff += 4
				bodyBytes := int(l - 4)
				outOff += copy(out[outOff:], colBody[cur:cur+bodyBytes])
				colCursors[c] = cur + bodyBytes
			case 0x05:
				l, n := binary.Uvarint(colBody[cur:])
				cur += n
				binary.LittleEndian.PutUint32(out[outOff:outOff+4], uint32(l))
				outOff += 4
				out[outOff] = colBody[cur] // subtype
				outOff++
				cur++
				outOff += copy(out[outOff:], colBody[cur:cur+int(l)])
				colCursors[c] = cur + int(l)
			}
		}
		out[outOff] = 0
		outOff++
		if outOff-docStart != dSize {
			releaseCollectionBatchScratch(&collectionBatchRawScratchPool, scratch)
			return nil, nil, ErrCorrupt
		}
	}
	if outOff != int(totalRaw) {
		releaseCollectionBatchScratch(&collectionBatchRawScratchPool, scratch)
		return nil, nil, ErrCorrupt
	}
	*scratch = out
	return out, scratch, nil
}

// validateCollectionInsertBatchBSONColumnar validates a decompressed version-6
// columnar body in place without allocating or reconstructing raw BSON
// documents, enforcing identical header, strictly-increasing ID, column-bounds,
// NUL-terminator, EOF, and 128 MiB decoded-size checks as full decode.
func validateCollectionInsertBatchBSONColumnar(colBody []byte) error {
	if len(colBody) < 12 {
		return ErrCorrupt
	}
	off := 0
	if binary.LittleEndian.Uint16(colBody[off:off+2]) != collectionBatchBSONColumnarInnerVersion {
		return ErrCorrupt
	}
	off += 2
	colLen := binary.LittleEndian.Uint32(colBody[off : off+4])
	off += 4
	docCountU32 := binary.LittleEndian.Uint32(colBody[off : off+4])
	off += 4
	fieldCountU16 := binary.LittleEndian.Uint16(colBody[off : off+2])
	off += 2
	if colLen == 0 || docCountU32 < 2 || fieldCountU16 == 0 || int(fieldCountU16) > collectionBatchBSONColumnarMaxFields {
		return ErrCorrupt
	}
	if uint64(colLen) > uint64(len(colBody)-off) {
		return ErrCorrupt
	}
	off += int(colLen)
	docCount, err := commandPayloadCountToInt(docCountU32)
	if err != nil {
		return err
	}
	ncols := int(fieldCountU16)

	var types [collectionBatchBSONColumnarMaxFields]byte
	var widths [collectionBatchBSONColumnarMaxFields]int8
	fixedPerDocBase := uint64(5)
	minPerDocColBytes := uint64(2)
	for c := 0; c < ncols; c++ {
		if off+3 > len(colBody) {
			return ErrCorrupt
		}
		typ := colBody[off]
		off++
		if !bsonColumnarTypeSupported(typ) {
			return ErrCorrupt
		}
		keyLen := int(binary.LittleEndian.Uint16(colBody[off : off+2]))
		off += 2
		if keyLen == 0 || off+keyLen > len(colBody) {
			return ErrCorrupt
		}
		if bytes.IndexByte(colBody[off:off+keyLen], 0) >= 0 {
			return ErrCorrupt
		}
		off += keyLen
		w := bsonColumnarFixedWidth(typ)
		types[c] = typ
		widths[c] = int8(w)
		fixedPerDocBase += uint64(1 + keyLen + 1)
		if w >= 0 {
			fixedPerDocBase += uint64(w)
			minPerDocColBytes += uint64(w)
		} else {
			minPerDocColBytes += 1
		}
	}
	if uint64(docCount) > uint64(len(colBody)-off)/minPerDocColBytes {
		return ErrCorrupt
	}
	totalRaw := uint64(10) + uint64(colLen)
	minPerDocRaw := uint64(8) + 1 + fixedPerDocBase
	if totalRaw > collectionBatchS2MaxDecodedBytes || uint64(docCount) > (collectionBatchS2MaxDecodedBytes-totalRaw)/minPerDocRaw {
		return ErrRecordTooLarge
	}

	var prevID []byte
	for i := 0; i < docCount; i++ {
		idLen, n := binary.Uvarint(colBody[off:])
		if n <= 0 || idLen == 0 || idLen > uint64(len(colBody)-off-n) {
			return ErrCorrupt
		}
		off += n
		id := colBody[off : off+int(idLen)]
		off += int(idLen)
		if i > 0 && bytes.Compare(prevID, id) >= 0 {
			return ErrCorrupt
		}
		prevID = id
		extra := uint64(8) + idLen + fixedPerDocBase
		if extra > collectionBatchS2MaxDecodedBytes-totalRaw {
			return ErrRecordTooLarge
		}
		totalRaw += extra
	}

	for c := 0; c < ncols; c++ {
		if w := int(widths[c]); w >= 0 {
			need := uint64(docCount) * uint64(w)
			if need > uint64(len(colBody)-off) {
				return ErrCorrupt
			}
			off += int(need)
			continue
		}
		switch types[c] {
		case 0x02:
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 || l < 1 || l > uint64(len(colBody)-off-n) {
					return ErrCorrupt
				}
				off += n
				if colBody[off+int(l)-1] != 0 {
					return ErrCorrupt
				}
				off += int(l)
				add := uint64(4) + l
				if add > collectionBatchS2MaxDecodedBytes-totalRaw {
					return ErrRecordTooLarge
				}
				totalRaw += add
			}
		case 0x03, 0x04:
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 || l < 5 {
					return ErrCorrupt
				}
				bodyBytes := l - 4
				if bodyBytes > uint64(len(colBody)-off-n) {
					return ErrCorrupt
				}
				off += n
				if colBody[off+int(bodyBytes)-1] != 0 {
					return ErrCorrupt
				}
				off += int(bodyBytes)
				if l > collectionBatchS2MaxDecodedBytes-totalRaw {
					return ErrRecordTooLarge
				}
				totalRaw += l
			}
		case 0x05:
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 {
					return ErrCorrupt
				}
				rem := uint64(len(colBody) - off - n)
				if rem < 1 || l > rem-1 {
					return ErrCorrupt
				}
				off += n + 1 + int(l)
				add := uint64(5) + l
				if add > collectionBatchS2MaxDecodedBytes-totalRaw {
					return ErrRecordTooLarge
				}
				totalRaw += add
			}
		default:
			return ErrCorrupt
		}
	}
	if off != len(colBody) {
		return ErrCorrupt
	}
	return nil
}
