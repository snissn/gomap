package pco

import (
	"encoding/binary"
	"errors"
)

// bitWriter packs variable-width unsigned offsets (0..64 bits) LSB-first
// into a byte slice using a 64-bit register accumulator.
type bitWriter struct {
	buf       []byte
	acc       uint64
	nbits     uint
	totalBits uint64
}

func (w *bitWriter) reset(dst []byte) {
	w.buf = dst[:0]
	w.acc = 0
	w.nbits = 0
	w.totalBits = 0
}

func (w *bitWriter) writeBits(v uint64, nb uint8) {
	if nb == 0 {
		return
	}
	if nb < 64 {
		v &= (uint64(1) << nb) - 1
	}
	w.totalBits += uint64(nb)
	if w.nbits+uint(nb) < 64 {
		w.acc |= v << w.nbits
		w.nbits += uint(nb)
		return
	}
	w.acc |= v << w.nbits
	w.buf = binary.LittleEndian.AppendUint64(w.buf, w.acc)
	rem := w.nbits + uint(nb) - 64
	if rem > 0 {
		w.acc = v >> (64 - w.nbits)
	} else {
		w.acc = 0
	}
	w.nbits = rem
}

func (w *bitWriter) finish() ([]byte, uint64) {
	for w.nbits >= 8 {
		w.buf = append(w.buf, byte(w.acc))
		w.acc >>= 8
		w.nbits -= 8
	}
	if w.nbits > 0 {
		w.buf = append(w.buf, byte(w.acc&((uint64(1)<<w.nbits)-1)))
		w.acc = 0
		w.nbits = 0
	}
	return w.buf, w.totalBits
}

// bitReader unpacks variable-width unsigned offsets (0..64 bits) LSB-first
// from a byte slice using a 64-bit register accumulator.
type bitReader struct {
	buf       []byte
	pos       int
	acc       uint64
	nbits     uint
	remBits   uint64
	totalBits uint64
}

func initBitReader(buf []byte, totalBits uint64) (bitReader, error) {
	wantBytes := int((totalBits + 7) >> 3)
	if len(buf) != wantBytes {
		return bitReader{}, errOffsetLengthMismatch()
	}
	if totalBits > 0 {
		if tail := uint(totalBits & 7); tail != 0 {
			if buf[len(buf)-1]>>tail != 0 {
				return bitReader{}, errOffsetNonZeroPadding()
			}
		}
	}
	r := bitReader{
		buf:       buf,
		remBits:   totalBits,
		totalBits: totalBits,
	}
	r.refill()
	return r, nil
}

func (r *bitReader) refill() {
	if r.nbits > 56 || r.pos >= len(r.buf) {
		return
	}
	if r.pos+8 <= len(r.buf) {
		word := binary.LittleEndian.Uint64(r.buf[r.pos:])
		r.acc |= word << r.nbits
		consumed := (64 - r.nbits) >> 3
		r.pos += int(consumed)
		r.nbits += consumed << 3
		return
	}
	for r.nbits <= 56 && r.pos < len(r.buf) {
		r.acc |= uint64(r.buf[r.pos]) << r.nbits
		r.pos++
		r.nbits += 8
	}
}

func (r *bitReader) readBits(nb uint8) (uint64, error) {
	if nb == 0 {
		return 0, nil
	}
	if uint64(nb) > r.remBits {
		return 0, errOffsetTruncated()
	}
	if nb <= 56 {
		if r.nbits < uint(nb) {
			r.refill()
		}
		v := r.acc & ((uint64(1) << nb) - 1)
		r.acc >>= nb
		r.nbits -= uint(nb)
		r.remBits -= uint64(nb)
		return v, nil
	}
	lo, err := r.readBits(32)
	if err != nil {
		return 0, err
	}
	hi, err := r.readBits(nb - 32)
	if err != nil {
		return 0, err
	}
	return lo | (hi << 32), nil
}

func (r *bitReader) finish() error {
	if r.remBits != 0 {
		return errOffsetTrailingBits()
	}
	return nil
}

// ansBitWriter writes tANS renormalization bits MSB-first into a byte slice
// so ansBitReader can decode them backward LSB-first with BigEndian bulk refills.
type ansBitWriter struct {
	buf       []byte
	acc       uint64
	nbits     uint
	totalBits uint64
}

func (w *ansBitWriter) reset(dst []byte) {
	w.buf = dst[:0]
	w.acc = 0
	w.nbits = 0
	w.totalBits = 0
}

func (w *ansBitWriter) writeBits(v uint64, nb uint8) {
	if nb == 0 {
		return
	}
	v &= (uint64(1) << nb) - 1
	w.acc = (w.acc << nb) | v
	w.nbits += uint(nb)
	w.totalBits += uint64(nb)
	if w.nbits >= 32 {
		w.nbits -= 32
		w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(w.acc>>w.nbits))
	}
}

func (w *ansBitWriter) finish() ([]byte, uint64) {
	for w.nbits >= 8 {
		w.nbits -= 8
		w.buf = append(w.buf, byte(w.acc>>w.nbits))
	}
	if w.nbits > 0 {
		w.buf = append(w.buf, byte(w.acc&((uint64(1)<<w.nbits)-1)))
		w.acc = 0
		w.nbits = 0
	}
	return w.buf, w.totalBits
}

// ansBitReader reads tANS renormalization bits backward LSB-first from buf.
type ansBitReader struct {
	buf   []byte
	pos   int
	acc   uint64
	nbits uint
}

func initANSBitReader(buf []byte, totalBits uint64) (ansBitReader, error) {
	wantBytes := int((totalBits + 7) >> 3)
	if len(buf) != wantBytes {
		return ansBitReader{}, errANSLengthMismatch()
	}
	if totalBits == 0 {
		return ansBitReader{}, nil
	}
	lastPos := len(buf) - 1
	remBits := uint(((totalBits - 1) & 7) + 1)
	if remBits < 8 && (buf[lastPos]>>remBits) != 0 {
		return ansBitReader{}, errANSNonZeroPadding()
	}
	r := ansBitReader{
		buf:   buf,
		pos:   lastPos,
		acc:   uint64(buf[lastPos]),
		nbits: remBits,
	}
	r.refill()
	return r, nil
}

func (r *ansBitReader) refill() {
	if r.nbits > 56 || r.pos <= 0 {
		return
	}
	if r.pos >= 8 {
		needBytes := (64 - r.nbits) >> 3
		if needBytes > 7 {
			needBytes = 7
		}
		word := binary.BigEndian.Uint64(r.buf[r.pos-8 : r.pos])
		mask := (uint64(1) << (needBytes << 3)) - 1
		r.acc |= (word & mask) << r.nbits
		r.nbits += needBytes << 3
		r.pos -= int(needBytes)
		return
	}
	for r.nbits <= 56 && r.pos > 0 {
		r.pos--
		r.acc |= uint64(r.buf[r.pos]) << r.nbits
		r.nbits += 8
	}
}

func (r *ansBitReader) readBits(nb uint8) (uint16, error) {
	if nb == 0 {
		return 0, nil
	}
	if r.nbits < uint(nb) {
		r.refill()
		if r.nbits < uint(nb) {
			return 0, errANSTruncated()
		}
	}
	v := uint16(r.acc & ((uint64(1) << nb) - 1))
	r.acc >>= nb
	r.nbits -= uint(nb)
	return v, nil
}

func (r *ansBitReader) finish() error {
	if r.pos != 0 || r.nbits != 0 {
		return errANSTrailingBits()
	}
	return nil
}

//go:noinline
func errOffsetLengthMismatch() error {
	return errors.New("pco: offset bitstream length mismatch")
}

//go:noinline
func errOffsetNonZeroPadding() error {
	return errors.New("pco: offset bitstream has non-zero padding bits")
}

//go:noinline
func errOffsetTruncated() error {
	return errors.New("pco: offset bitstream truncated")
}

//go:noinline
func errOffsetTrailingBits() error {
	return errors.New("pco: offset bitstream has trailing unconsumed bits")
}

//go:noinline
func errANSLengthMismatch() error {
	return errors.New("pco: ans bitstream length mismatch")
}

//go:noinline
func errANSNonZeroPadding() error {
	return errors.New("pco: ans bitstream has non-zero padding bits")
}

//go:noinline
func errANSTruncated() error {
	return errors.New("pco: ans bitstream truncated")
}

//go:noinline
func errANSTrailingBits() error {
	return errors.New("pco: ans bitstream has trailing unconsumed bits")
}
