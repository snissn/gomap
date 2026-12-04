package collections

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	// td1sSlottedMinFields is the minimum field count for slotted encoding of
	// root TD1D documents and nested templateV1KindSlottedObject values.
	td1sSlottedMinFields = 4

	// td1sSlottedRootSentinel is written immediately after "TD1D" for slotted
	// root stored documents. Valid numeric template IDs are always >= 1, so a
	// leading 0x00 byte unambiguously identifies slotted root TD1D.
	td1sSlottedRootSentinel byte = 0x00
)

// td1sMeta encodes the slotted payload body length (offset table + field
// values) and the wide-offset flag (bit 0: 0=uint16 LE when valuesLen<=65535,
// 1=uint32 LE when valuesLen>65535).
func td1sMeta(fieldCount, valuesLen int) (meta uint64, wide bool, tableLen int) {
	wide = valuesLen > 0xFFFF
	if wide {
		tableLen = (fieldCount - 1) * 4
		return (uint64(tableLen+valuesLen) << 1) | 1, true, tableLen
	}
	tableLen = (fieldCount - 1) * 2
	return uint64(tableLen+valuesLen) << 1, false, tableLen
}

// td1sAppendSlottedPayload appends uvarint(meta) || (fieldCount-1)*offsets || values.
// offsets must have length >= fieldCount-1, where offsets[i-1] is the byte
// offset of field i (1 <= i < fieldCount) relative to the start of values.
func td1sAppendSlottedPayload(dst []byte, fieldCount int, offsets []int, values []byte) []byte {
	meta, wide, _ := td1sMeta(fieldCount, len(values))
	dst = appendTemplateV1Uvarint(dst, meta)
	if !wide {
		var buf [2]byte
		for i := 0; i < fieldCount-1; i++ {
			binary.LittleEndian.PutUint16(buf[:], uint16(offsets[i]))
			dst = append(dst, buf[:]...)
		}
	} else {
		var buf [4]byte
		for i := 0; i < fieldCount-1; i++ {
			binary.LittleEndian.PutUint32(buf[:], uint32(offsets[i]))
			dst = append(dst, buf[:]...)
		}
	}
	return append(dst, values...)
}

func td1sSplitSlottedBody(body []byte, wide bool, fieldCount int) (table []byte, fieldValues []byte, err error) {
	if fieldCount < 1 {
		return nil, nil, errors.New("collections: malformed slotted template-v1 object")
	}
	offsetWidth := 2
	if wide {
		offsetWidth = 4
	}
	tableLen := (fieldCount - 1) * offsetWidth
	if tableLen > len(body) {
		return nil, nil, errors.New("collections: malformed slotted template-v1 offset table")
	}
	return body[:tableLen], body[tableLen:], nil
}

func td1sReadOffset(table []byte, wide bool, idx int) int {
	if !wide {
		off := idx * 2
		return int(binary.LittleEndian.Uint16(table[off : off+2]))
	}
	off := idx * 4
	return int(binary.LittleEndian.Uint32(table[off : off+4]))
}

func td1sSlotRange(table, fieldValues []byte, wide bool, fieldCount, slotIdx int) (start, end int, err error) {
	if slotIdx < 0 || slotIdx >= fieldCount {
		return 0, 0, errors.New("collections: template-v1 slot index out of range")
	}
	if slotIdx == 0 {
		start = 0
	} else {
		start = td1sReadOffset(table, wide, slotIdx-1)
	}
	if slotIdx == fieldCount-1 {
		end = len(fieldValues)
	} else {
		end = td1sReadOffset(table, wide, slotIdx)
	}
	if start > end || end > len(fieldValues) {
		return 0, 0, errors.New("collections: malformed slotted template-v1 offset table")
	}
	return start, end, nil
}

func td1sValidateOffsets(table, fieldValues []byte, wide bool, fieldCount int) error {
	prev := 0
	vLen := len(fieldValues)
	for i := 0; i < fieldCount-1; i++ {
		cur := td1sReadOffset(table, wide, i)
		if cur < prev || cur > vLen {
			return errors.New("collections: malformed slotted template-v1 offset table")
		}
		prev = cur
	}
	return nil
}

// td1sReadStoredSlottedObject reads uvarint(id) || uvarint(meta) || body after
// the templateV1KindSlottedObject tag has been consumed, advancing *pos past
// the entire nested slotted object in O(1).
func td1sReadStoredSlottedObject(raw []byte, pos *int) (templateV1ObjectRef, error) {
	var id uint64
	p := *pos
	if p < len(raw) && raw[p] > 0 && raw[p] < 0x80 {
		id = uint64(raw[p])
		p++
		*pos = p
	} else {
		var err error
		id, err = readTemplateV1TemplateID(raw, pos)
		if err != nil {
			return templateV1ObjectRef{}, fmt.Errorf("collections: malformed template-v1 slotted object: %w", err)
		}
		p = *pos
	}
	var meta uint64
	if p < len(raw) && raw[p] < 0x80 {
		meta = uint64(raw[p])
		p++
		*pos = p
	} else {
		var err error
		meta, err = readTemplateV1Uvarint(raw, pos)
		if err != nil {
			return templateV1ObjectRef{}, fmt.Errorf("collections: malformed template-v1 slotted object meta: %w", err)
		}
	}
	wide := (meta & 1) != 0
	bodyLen := meta >> 1
	if bodyLen > uint64(len(raw)-*pos) {
		return templateV1ObjectRef{}, errors.New("collections: malformed template-v1 slotted object length")
	}
	bodyStart := *pos
	*pos += int(bodyLen)
	return templateV1ObjectRef{
		templateID: id,
		values:     raw[bodyStart:*pos],
		slotted:    true,
		wide:       wide,
	}, nil
}

// td1sReadHashSlottedObject reads hash[32] || uvarint(meta) || body after the
// templateV1KindSlottedObject tag has been consumed in a TD1H document.
func td1sReadHashSlottedObject(raw []byte, pos *int) (hash [32]byte, body []byte, wide bool, err error) {
	if len(raw)-*pos < len(hash) {
		return hash, nil, false, errors.New("collections: malformed template-v1 slotted object")
	}
	copy(hash[:], raw[*pos:*pos+len(hash)])
	*pos += len(hash)
	meta, err := readTemplateV1Uvarint(raw, pos)
	if err != nil {
		return hash, nil, false, fmt.Errorf("collections: malformed template-v1 slotted object meta: %w", err)
	}
	wide = (meta & 1) != 0
	bodyLen := meta >> 1
	if bodyLen > uint64(len(raw)-*pos) {
		return hash, nil, false, errors.New("collections: malformed template-v1 slotted object length")
	}
	bodyStart := *pos
	*pos += int(bodyLen)
	return hash, raw[bodyStart:*pos], wide, nil
}

func td1sDecodeSlottedObjectFields(id uint64, body []byte, wide bool, resolver templateV1Resolver) (map[string]any, error) {
	if resolver == nil {
		return nil, errTemplateV1MissingResolver
	}
	tpl, err := resolver.lookupTemplateV1(id)
	if err != nil {
		return nil, err
	}
	table, fieldValues, err := td1sSplitSlottedBody(body, wide, len(tpl.fields))
	if err != nil {
		return nil, err
	}
	if err := td1sValidateOffsets(table, fieldValues, wide, len(tpl.fields)); err != nil {
		return nil, err
	}
	pos := 0
	out := make(map[string]any, len(tpl.fields))
	for i, field := range tpl.fields {
		if i > 0 && pos != td1sReadOffset(table, wide, i-1) {
			return nil, errors.New("collections: malformed slotted template-v1 offset table")
		}
		value, err := decodeTemplateV1Value(fieldValues, &pos, resolver)
		if err != nil {
			return nil, fmt.Errorf("collections: template-v1 field %q: %w", field, err)
		}
		out[field] = value
	}
	if pos != len(fieldValues) {
		return nil, errors.New("collections: trailing template-v1 object values")
	}
	return out, nil
}

func td1sValidateSlottedObjectValues(id uint64, body []byte, wide bool, resolver templateV1Resolver) error {
	if resolver == nil {
		return errTemplateV1MissingResolver
	}
	tpl, err := resolver.lookupTemplateV1(id)
	if err != nil {
		return err
	}
	table, fieldValues, err := td1sSplitSlottedBody(body, wide, len(tpl.fields))
	if err != nil {
		return err
	}
	if err := td1sValidateOffsets(table, fieldValues, wide, len(tpl.fields)); err != nil {
		return err
	}
	pos := 0
	for i := range tpl.fields {
		if i > 0 && pos != td1sReadOffset(table, wide, i-1) {
			return errors.New("collections: malformed slotted template-v1 offset table")
		}
		if err := skipTemplateV1Value(fieldValues, &pos, resolver); err != nil {
			return err
		}
	}
	if pos != len(fieldValues) {
		return errors.New("collections: trailing template-v1 object values")
	}
	return nil
}

// td1sScanValuesAndOffsets performs a single-pass scan of raw (fieldCount
// concatenated TD1H values), recording the starting byte offset of fields
// 1..fieldCount-1 in offsets and reporting whether any nested object requires
// hash-to-ID conversion.
func td1sScanValuesAndOffsets(raw []byte, fieldCount int, offsets []int) (bool, []int, error) {
	need := fieldCount - 1
	if cap(offsets) < need {
		offsets = make([]int, need)
	} else {
		offsets = offsets[:need]
	}
	pos := 0
	nRaw := len(raw)
	for i := 0; i < fieldCount; i++ {
		if i > 0 {
			offsets[i-1] = pos
		}
		if pos >= nRaw {
			return false, nil, errors.New("collections: malformed template-v1 value")
		}
		kind := raw[pos]
		switch kind {
		case templateV1KindNull, templateV1KindFalse, templateV1KindTrue:
			pos++
			continue
		case templateV1KindFloat64, templateV1KindInt64, templateV1KindUint64:
			if nRaw-pos < 9 {
				return false, nil, errors.New("collections: malformed template-v1 number")
			}
			pos += 9
			continue
		case templateV1KindString, templateV1KindBytes:
			if pos+1 < nRaw && raw[pos+1] < 0x80 {
				next := pos + 2 + int(raw[pos+1])
				if next > nRaw {
					return false, nil, errors.New("collections: malformed template-v1 string")
				}
				pos = next
				continue
			}
		case templateV1KindObject, templateV1KindSlottedObject:
			return true, offsets, nil
		}
		needsConversion, err := templateV1ValueNeedsHashConversion(raw, &pos)
		if err != nil || needsConversion {
			return needsConversion, offsets, err
		}
	}
	if pos != nRaw {
		return false, nil, errors.New("collections: trailing template-v1 object values")
	}
	return false, offsets, nil
}

// td1sExtractEscapedPathValue splits rawPath with backslash-escape support
// (\. and \\) and extracts the field value from root.
func td1sExtractEscapedPathValue(root templateV1ObjectRef, rawPath string, resolver templateV1Resolver) ([]byte, bool, error) {
	segs, err := projSplitEscapedFieldPath(rawPath)
	if err != nil {
		return nil, false, err
	}
	return templateV1ExtractPathValue(root, segs, resolver)
}
