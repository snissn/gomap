package collections

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/memtable"
)

var ErrTextIndexStorageCorrupt = errors.New("collections: malformed text index storage")

type textTokenOffset struct {
	Start uint32
	End   uint32
}

type textDocumentStateValue struct {
	Fields []textDocumentFieldState
}

type textDocumentFieldState struct {
	Field  string
	Length uint32
	Terms  []textDocumentTermState
}

type textDocumentTermState struct {
	Term      string
	Frequency uint32
	Positions []uint32
	Offsets   []textTokenOffset
}

type textStatsCorpusValue struct {
	DocumentCount uint64
}

type textStatsTermValue struct {
	DocumentFrequency  uint64
	TotalTermFrequency uint64
}

type textStatsFieldValue struct {
	DocumentCount   uint64
	TotalTokenCount uint64
}

func compareTextStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func encodedTextStringLen(value string) int {
	return textUvarintLen(uint64(len(value))) + len(value)
}

func encodedTextUint32SliceLen(values []uint32) int {
	n := textUvarintLen(uint64(len(values)))
	for _, value := range values {
		n += textUvarintLen(uint64(value))
	}
	return n
}

func encodedTextOffsetSliceLen(values []textTokenOffset) int {
	n := textUvarintLen(uint64(len(values)))
	for _, value := range values {
		n += textUvarintLen(uint64(value.Start))
		n += textUvarintLen(uint64(value.End))
	}
	return n
}

func textUvarintLen(value uint64) int {
	n := 1
	for value >= 0x80 {
		value >>= 7
		n++
	}
	return n
}

func appendTextBytes(dst []byte, value []byte) []byte {
	dst = appendTextUvarint(dst, uint64(len(value)))
	return append(dst, value...)
}

func appendTextString(dst []byte, value string) []byte {
	return appendTextBytes(dst, []byte(value))
}

func appendTextUvarint(dst []byte, value uint64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], value)
	return append(dst, buf[:n]...)
}

func appendTextUint32Slice(dst []byte, values []uint32) []byte {
	dst = appendTextUvarint(dst, uint64(len(values)))
	for _, value := range values {
		dst = appendTextUvarint(dst, uint64(value))
	}
	return dst
}

func appendTextOffsetSlice(dst []byte, values []textTokenOffset) []byte {
	dst = appendTextUvarint(dst, uint64(len(values)))
	for _, value := range values {
		dst = appendTextUvarint(dst, uint64(value.Start))
		dst = appendTextUvarint(dst, uint64(value.End))
	}
	return dst
}

// Width/count checks precede make even for malformed input. The callback is
// borrowed from the existing scope; this value retains no decoded resources.
// err distinguishes admission refusal from malformed grammar without changing
// the legacy parser's error text or classifying capacity as corruption.
type textDecodeAdmission struct {
	admit func(uint64) error
	err   error
}

func (a *textDecodeAdmission) array(count, width uint64) error {
	if a == nil || a.admit == nil {
		return nil
	}
	if width == 0 || count > uint64(int(^uint(0)>>1))/width {
		a.err = memtable.ErrCOWCapacity
		return a.err
	}
	a.err = a.admit(memtable.COWAllocationCharge(count * width))
	return a.err
}

type textCursor struct {
	buf []byte
	pos int
}

func (c *textCursor) remaining() int {
	if c == nil || c.pos >= len(c.buf) {
		return 0
	}
	return len(c.buf) - c.pos
}

func (c *textCursor) readUvarint() (uint64, error) {
	if c == nil || c.pos >= len(c.buf) {
		return 0, io.ErrUnexpectedEOF
	}
	if b := c.buf[c.pos]; b < 0x80 {
		c.pos++
		return uint64(b), nil
	}
	value, n := binary.Uvarint(c.buf[c.pos:])
	if n == 0 {
		return 0, io.ErrUnexpectedEOF
	}
	if n < 0 {
		return 0, errors.New("varint overflow")
	}
	c.pos += n
	return value, nil
}

func (c *textCursor) readBytes() ([]byte, error) {
	length, err := c.readUvarint()
	if err != nil {
		return nil, err
	}
	if length > uint64(c.remaining()) {
		return nil, io.ErrUnexpectedEOF
	}
	start := c.pos
	c.pos += int(length)
	return c.buf[start:c.pos], nil
}

func (c *textCursor) readString() (string, error) {
	return c.readStringAdmitted(nil)
}

func (c *textCursor) readStringAdmitted(allocation *textDecodeAdmission) (string, error) {
	value, err := c.readBytes()
	if err != nil {
		return "", err
	}
	if err := allocation.array(uint64(len(value)), 1); err != nil {
		return "", err
	}
	return string(value), nil
}

func (c *textCursor) readStringIntern(interns []string) (string, error) {
	value, err := c.readBytes()
	if err != nil {
		return "", err
	}
	for _, intern := range interns {
		if textBytesEqualString(value, intern) {
			return intern, nil
		}
	}
	return string(value), nil
}

func textBytesEqualString(value []byte, intern string) bool {
	if len(value) != len(intern) {
		return false
	}
	for i, b := range value {
		if intern[i] != b {
			return false
		}
	}
	return true
}

func (c *textCursor) readUint32Slice() ([]uint32, error) {
	return c.readUint32SliceAdmitted(nil)
}

func (c *textCursor) readUint32SliceAdmitted(allocation *textDecodeAdmission) ([]uint32, error) {
	count, err := c.readUvarint()
	if err != nil {
		return nil, err
	}
	if count > uint64(c.remaining()+1) {
		return nil, errors.New("count too large")
	}
	if err := allocation.array(count, uint64(unsafe.Sizeof(uint32(0)))); err != nil {
		return nil, err
	}
	out := make([]uint32, 0, count)
	for i := uint64(0); i < count; i++ {
		value, err := c.readUvarint()
		if err != nil {
			return nil, err
		}
		if uint64(checkedTextUint32(value)) != value {
			return nil, errors.New("uint32 overflow")
		}
		out = append(out, uint32(value))
	}
	return out, nil
}

func (c *textCursor) skipUint32Slice() (uint64, error) {
	count, err := c.readUvarint()
	if err != nil {
		return 0, err
	}
	if count > uint64(c.remaining()+1) {
		return 0, errors.New("count too large")
	}
	for i := uint64(0); i < count; i++ {
		value, err := c.readUvarint()
		if err != nil {
			return 0, err
		}
		if uint64(checkedTextUint32(value)) != value {
			return 0, errors.New("uint32 overflow")
		}
	}
	return count, nil
}

func (c *textCursor) readOffsetSlice() ([]textTokenOffset, error) {
	return c.readOffsetSliceAdmitted(nil)
}

func (c *textCursor) readOffsetSliceAdmitted(allocation *textDecodeAdmission) ([]textTokenOffset, error) {
	count, err := c.readUvarint()
	if err != nil {
		return nil, err
	}
	if count > uint64(c.remaining()+1) {
		return nil, errors.New("count too large")
	}
	if err := allocation.array(count, uint64(unsafe.Sizeof(textTokenOffset{}))); err != nil {
		return nil, err
	}
	out := make([]textTokenOffset, 0, count)
	for i := uint64(0); i < count; i++ {
		start, err := c.readUvarint()
		if err != nil {
			return nil, err
		}
		end, err := c.readUvarint()
		if err != nil {
			return nil, err
		}
		if uint64(checkedTextUint32(start)) != start || uint64(checkedTextUint32(end)) != end {
			return nil, errors.New("uint32 overflow")
		}
		if end < start {
			return nil, errors.New("offset end before start")
		}
		out = append(out, textTokenOffset{Start: uint32(start), End: uint32(end)})
	}
	return out, nil
}

func (c *textCursor) skipOffsetSlice() (uint64, error) {
	count, err := c.readUvarint()
	if err != nil {
		return 0, err
	}
	if count > uint64(c.remaining()+1) {
		return 0, errors.New("count too large")
	}
	for i := uint64(0); i < count; i++ {
		start, err := c.readUvarint()
		if err != nil {
			return 0, err
		}
		end, err := c.readUvarint()
		if err != nil {
			return 0, err
		}
		if uint64(checkedTextUint32(start)) != start || uint64(checkedTextUint32(end)) != end {
			return 0, errors.New("uint32 overflow")
		}
		if end < start {
			return 0, errors.New("offset end before start")
		}
	}
	return count, nil
}

func checkedTextUint32(value uint64) uint32 {
	return uint32(value)
}

func errMalformedTextStorage(format string, args ...any) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: %s", ErrTextIndexStorageCorrupt, format)
	}
	return fmt.Errorf("%w: %s", ErrTextIndexStorageCorrupt, fmt.Sprintf(format, args...))
}

func errUnsupportedTextStorageVersion(component string, version byte) error {
	return fmt.Errorf("%w: unsupported %s version %d", ErrTextIndexStorageCorrupt, component, version)
}
