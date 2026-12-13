package memtable

import (
	"bytes"
	"math/bits"

	"github.com/cespare/xxhash/v2"
)

const (
	appendOnlyHashMinCap = 16
	// Keep max load factor at 70% (7/10) so linear probing stays short and at
	// least 30% of slots remain empty (guaranteeing termination).
	appendOnlyHashLoadNum = 7
	appendOnlyHashLoadDen = 10
)

// appendOnlyHashSlot is a 100% pointer-free hash table slot (16 bytes on
// 64-bit, 4 slots per 64-byte cache line) so Go's GC completely skips scanning
// the backing slice.
type appendOnlyHashSlot struct {
	hash       uint64
	entryPlus1 int
}

// appendOnlyHashIndex is a pointer-free open-addressed hash table mapping
// arbitrary byte-slice keys (stored in AppendOnly.entries) to their latest
// entry index.
//
// Because AppendOnly represents deletes as tombstone entries rather than
// removing keys from the latest index, slots are never deleted individually;
// overwrites update entryPlus1 in place.
type appendOnlyHashIndex struct {
	slots []appendOnlyHashSlot
	count int
}

func appendOnlyHashMaxLoad(capacity int) int {
	return (capacity * appendOnlyHashLoadNum) / appendOnlyHashLoadDen
}

func appendOnlyHashCapForEntries(n int) int {
	if n <= 0 {
		return appendOnlyHashMinCap
	}
	// Minimum slots s such that (s * 7) / 10 >= n:
	// ceil(n * 10 / 7) = (n*10 + 6) / 7.
	maxInt := int(^uint(0) >> 1)
	var minSlots int
	if n > (maxInt-6)/appendOnlyHashLoadDen {
		minSlots = maxInt
	} else {
		minSlots = (n*appendOnlyHashLoadDen + appendOnlyHashLoadNum - 1) / appendOnlyHashLoadNum
	}
	if minSlots <= appendOnlyHashMinCap {
		return appendOnlyHashMinCap
	}
	// Round up to next power of 2.
	shift := bits.Len(uint(minSlots - 1))
	if shift >= bits.UintSize-1 {
		return 1 << (bits.UintSize - 2)
	}
	return 1 << shift
}

func (t *appendOnlyHashIndex) len() int {
	return t.count
}

func (t *appendOnlyHashIndex) cap() int {
	return len(t.slots)
}

func (t *appendOnlyHashIndex) clear() {
	if len(t.slots) > 0 {
		clear(t.slots)
	}
	t.count = 0
}

func (t *appendOnlyHashIndex) drop() {
	t.slots = nil
	t.count = 0
}

func (t *appendOnlyHashIndex) reserve(hint int) {
	if hint <= 0 {
		return
	}
	needed := appendOnlyHashCapForEntries(hint)
	if len(t.slots) == 0 {
		t.slots = make([]appendOnlyHashSlot, needed)
		return
	}
	if len(t.slots) < needed {
		if t.count == 0 {
			t.slots = make([]appendOnlyHashSlot, needed)
		} else {
			t.grow(needed)
		}
	}
}

func (t *appendOnlyHashIndex) grow(newCap int) {
	if newCap < appendOnlyHashMinCap {
		newCap = appendOnlyHashMinCap
	}
	newSlots := make([]appendOnlyHashSlot, newCap)
	mask := uint64(newCap - 1)
	for _, slot := range t.slots {
		if slot.entryPlus1 == 0 {
			continue
		}
		pos := int(slot.hash & mask)
		for newSlots[pos].entryPlus1 != 0 {
			pos = int(uint64(pos+1) & mask)
		}
		newSlots[pos] = slot
	}
	t.slots = newSlots
}

func (t *appendOnlyHashIndex) get(entries []appendOnlyEntry, keyChunks, extKeys [][]byte, key []byte) (int, bool) {
	if t.count == 0 || len(t.slots) == 0 {
		return 0, false
	}
	return t.getWithHash(entries, keyChunks, extKeys, key, xxhash.Sum64(key))
}

func (t *appendOnlyHashIndex) getWithHash(entries []appendOnlyEntry, keyChunks, extKeys [][]byte, key []byte, h uint64) (int, bool) {
	slots := t.slots
	n := len(slots)
	if t.count == 0 || n == 0 {
		return 0, false
	}
	mask := uint64(n - 1)
	pos := int(h & mask)
	for {
		slot := slots[pos]
		if slot.entryPlus1 == 0 {
			return 0, false
		}
		if slot.hash == h {
			idx := slot.entryPlus1 - 1
			if idx >= 0 && idx < len(entries) {
				ent := &entries[idx]
				if int(ent.keyLen) == len(key) && bytes.Equal(appendOnlyEntryKeyView(ent, keyChunks, extKeys), key) {
					return idx, true
				}
			}
		}
		pos = int(uint64(pos+1) & mask)
	}
}

func (t *appendOnlyHashIndex) set(entries []appendOnlyEntry, keyChunks, extKeys [][]byte, key []byte, idx int, reserveHint int) {
	t.setWithHash(entries, keyChunks, extKeys, key, xxhash.Sum64(key), idx, reserveHint)
}

func (t *appendOnlyHashIndex) setWithHash(entries []appendOnlyEntry, keyChunks, extKeys [][]byte, key []byte, h uint64, idx int, reserveHint int) {
	if len(t.slots) == 0 {
		hint := reserveHint
		if hint < 1 {
			hint = 1
		}
		t.slots = make([]appendOnlyHashSlot, appendOnlyHashCapForEntries(hint))
	}
	slots := t.slots
	mask := uint64(len(slots) - 1)
	pos := int(h & mask)
	for {
		slot := slots[pos]
		if slot.entryPlus1 == 0 {
			slots[pos] = appendOnlyHashSlot{
				hash:       h,
				entryPlus1: idx + 1,
			}
			t.count++
			if t.count > appendOnlyHashMaxLoad(len(slots)) {
				t.grow(len(slots) * 2)
			}
			return
		}
		if slot.hash == h {
			existingIdx := slot.entryPlus1 - 1
			if existingIdx >= 0 && existingIdx < len(entries) {
				ent := &entries[existingIdx]
				if int(ent.keyLen) == len(key) && bytes.Equal(appendOnlyEntryKeyView(ent, keyChunks, extKeys), key) {
					slots[pos].entryPlus1 = idx + 1
					return
				}
			}
		}
		pos = int(uint64(pos+1) & mask)
	}
}

func (t *appendOnlyHashIndex) forEach(fn func(idx int)) {
	if t.count == 0 {
		return
	}
	for _, slot := range t.slots {
		if slot.entryPlus1 != 0 {
			fn(slot.entryPlus1 - 1)
		}
	}
}
