package collections

import (
	"encoding/binary"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func bsonFieldKeyHashString(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	h ^= h >> 16
	return h
}

func bsonFieldKeyHashBytes(b []byte) uint32 {
	var h uint32 = 2166136261
	for _, c := range b {
		h ^= uint32(c)
		h *= 16777619
	}
	h ^= h >> 16
	return h
}

// Scalar BSON extraction borrows raw fields; it does not decode an unrelated
// document payload. Use those fields for the existing conservative encoder and
// numeric-work bounds. Array traversal retains its original whole-source bound.
// This inspection allocates no path/value arrays and never replaces validation
// or the maintained index extractor.
func nativeJSONIndexedDocumentSource(document []byte, meta CollectionMeta) (int, bool) {
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatBSON {
		return len(document), false
	}
	if len(meta.Indexes) == 0 {
		return 64, true
	}
	if source, scalar, ok := nativeJSONIndexedDocumentSourceFast(document, meta); ok {
		return source, scalar
	}
	return nativeJSONIndexedDocumentSourceSlow(document, meta)
}

func nativeJSONIndexedDocumentSourceFast(document []byte, meta CollectionMeta) (int, bool, bool) {
	if len(document) < 5 || int(int32(binary.LittleEndian.Uint32(document[:4]))) != len(document) || document[len(document)-1] != 0 {
		return 0, false, false
	}
	var fields [64]string
	var weights [64]int
	var buckets [128]int8
	var next [64]int8
	for i := range buckets {
		buckets[i] = -1
	}
	fieldCount := 0
	addField := func(field string) bool {
		if strings.IndexByte(field, '.') >= 0 {
			return false
		}
		h := bsonFieldKeyHashString(field) & 127
		for idx := buckets[h]; idx >= 0; idx = next[idx] {
			if fields[idx] == field {
				weights[idx]++
				return true
			}
		}
		if fieldCount >= len(fields) {
			return false
		}
		idx := fieldCount
		fieldCount++
		fields[idx] = field
		weights[idx] = 1
		next[idx] = buckets[h]
		buckets[h] = int8(idx)
		return true
	}
	for i := range meta.Indexes {
		index := &meta.Indexes[i]
		if len(index.Components) == 0 {
			if !addField(index.Field) {
				return 0, false, false
			}
		} else {
			for j := range index.Components {
				if !addField(index.Components[j].Field) {
					return 0, false, false
				}
			}
		}
	}
	if fieldCount == 0 {
		return 64, true, true
	}
	const maxInt = int(^uint(0) >> 1)
	var foundMask uint64
	foundCount := 0
	source := 0
	rem := document[4 : len(document)-1]
	for len(rem) > 0 && foundCount < fieldCount {
		elemType, keyBytes, valBytes, nextRem, ok := readBSONElementFast(rem)
		if !ok {
			return 0, false, false
		}
		rem = nextRem
		h := bsonFieldKeyHashBytes(keyBytes) & 127
		for idx := buckets[h]; idx >= 0; idx = next[idx] {
			bit := uint64(1) << uint(idx)
			if foundMask&bit != 0 {
				continue
			}
			target := fields[idx]
			if len(keyBytes) == len(target) && string(keyBytes) == target {
				if bson.Type(elemType) == bson.TypeArray {
					return len(document), false, true
				}
				n := len(valBytes)
				if n > maxInt-16 {
					return len(document), false, true
				}
				n += 16
				switch bson.Type(elemType) {
				case bson.TypeInt32, bson.TypeInt64, bson.TypeDouble, bson.TypeDecimal128:
					n = max(n, bsonIndexKeyNumericV2MaxDigits)
				}
				w := weights[idx]
				if w > 1 && n > maxInt/w {
					return len(document), false, true
				}
				contrib := n * w
				if contrib > maxInt-source {
					return len(document), false, true
				}
				source += contrib
				foundMask |= bit
				foundCount++
				break
			}
		}
	}
	// Missing fields contribute 16 bytes per index/component reference, matching
	// bson.Raw.Lookup returning a zero RawValue (len == 0 -> 0 + 16).
	if foundCount < fieldCount {
		for idx := 0; idx < fieldCount; idx++ {
			if foundMask&(uint64(1)<<uint(idx)) != 0 {
				continue
			}
			w := weights[idx]
			if 16 > maxInt/w {
				return len(document), false, true
			}
			contrib := 16 * w
			if contrib > maxInt-source {
				return len(document), false, true
			}
			source += contrib
		}
	}
	return max(64, source), true, true
}

func nativeJSONIndexedDocumentSourceSlow(document []byte, meta CollectionMeta) (int, bool) {
	source := 0
	add := func(field string) bool {
		value, scalar := nativeBSONScalarIndexPath(bson.Raw(document), field)
		if !scalar {
			return false
		}
		n := len(value.Value)
		if n > int(^uint(0)>>1)-16 {
			return false
		}
		n += 16
		switch value.Type {
		case bson.TypeInt32, bson.TypeInt64, bson.TypeDouble, bson.TypeDecimal128:
			n = max(n, bsonIndexKeyNumericV2MaxDigits)
		}
		if n > int(^uint(0)>>1)-source {
			return false
		}
		source += n
		return true
	}
	for _, index := range meta.Indexes {
		if len(index.Components) == 0 {
			if !add(index.Field) {
				return len(document), false
			}
		} else {
			for _, component := range index.Components {
				if !add(component.Field) {
					return len(document), false
				}
			}
		}
	}
	return max(64, source), true
}

func nativeBSONScalarIndexPath(raw bson.Raw, field string) (bson.RawValue, bool) {
	for {
		head, tail, more := strings.Cut(field, ".")
		value := raw.Lookup(head)
		if value.Type == bson.TypeArray {
			return bson.RawValue{}, false
		}
		if !more || value.IsZero() {
			return value, true
		}
		next, ok := value.DocumentOK()
		if !ok {
			return bson.RawValue{}, true
		}
		raw, field = next, tail
	}
}
