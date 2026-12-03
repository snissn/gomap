// Shared storage operations. Output buffers are caller-owned and never retained.
// This fixed-size key/value ABI is a measured spike, not a general-purpose SDK.
package ops

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	tree "github.com/snissn/gomap/TreeDB"
	"runtime"
	"sync"
	"sync/atomic"
)

const (
	KeyCount   = 16384
	KeyBytes   = 8
	ValueBytes = 128
)

const (
	OpRead  = 0
	OpWrite = 1
	OpNoop  = 2
)

const (
	StatusMissing     int32 = -1
	StatusShortBuffer int32 = -2
	StatusInvalid     int32 = -3
	StatusFailure     int32 = -4
	StatusWrongLength int32 = -5
)

type DB = tree.DB

func Open(dir string) (*DB, error) {
	db, err := tree.Open(tree.OptionsFor(tree.ProfileCommandWALDurable, dir))
	if err == nil && (db.ResolvedProfile() != tree.ProfileCommandWALDurable || db.DurabilityMode() != "wal_on_sync") {
		db.Close()
		return nil, fmt.Errorf("unexpected durability %s", db.DurabilityMode())
	}
	return db, err
}

// IO executes a single or packed batched read, sync write, or no-op boundary
// control against db. Single-key reads use DB.GetAppend (zero-allocation pooled
// backend guard); batched reads acquire one consistent Snapshot and reuse
// caller-owned output slices via Snapshot.GetAppend. Public SetSync and
// Batch.Set copy key/value inputs on ingress before returning, so caller
// buffers may be reused immediately. For batched reads, this fixed-size example
// requires every returned value to have length valueBytes. Status codes are
// stable even for missing vs present-empty values. A failed batched read may
// leave partial output.
func IO(db *DB, op, batchSize, keyBytes, valueBytes int, keys, values []byte) int32 {
	if !ValidShape(batchSize, keyBytes, valueBytes) || len(keys) != batchSize*keyBytes || len(values) != batchSize*valueBytes {
		return StatusInvalid
	}
	if op == OpNoop {
		return int32(batchSize * valueBytes)
	}
	if db == nil {
		return StatusInvalid
	}
	if op == OpRead {
		if batchSize == 1 {
			val, err := db.GetAppend(keys, values[:0:valueBytes])
			if err != nil {
				if errors.Is(err, tree.ErrKeyNotFound) {
					return StatusMissing
				}
				return StatusFailure
			}
			if len(val) > valueBytes {
				return StatusShortBuffer
			}
			if len(val) > 0 && &val[0] != &values[0] {
				copy(values, val)
			}
			return int32(len(val))
		}
		return ioReadMany(db, batchSize, keyBytes, valueBytes, keys, values)
	}
	if op == OpWrite {
		if batchSize == 1 {
			if err := db.SetSync(keys, values); err != nil {
				return StatusFailure
			}
			return 0
		}
		batch := db.NewBatchWithSize(batchSize)
		if batch == nil {
			return StatusFailure
		}
		defer batch.Close()
		for i := 0; i < batchSize; i++ {
			if err := batch.Set(keys[i*keyBytes:(i+1)*keyBytes], values[i*valueBytes:(i+1)*valueBytes]); err != nil {
				return StatusFailure
			}
		}
		if err := batch.WriteSync(); err != nil {
			return StatusFailure
		}
		return 0
	}
	return StatusInvalid
}

func ioReadMany(db *DB, batchSize, keyBytes, valueBytes int, keys, values []byte) int32 {
	snap := db.AcquireSnapshot()
	if snap == nil {
		return StatusFailure
	}
	defer snap.Close()
	for i := 0; i < batchSize; i++ {
		dst := values[i*valueBytes : (i+1)*valueBytes : (i+1)*valueBytes]
		val, err := snap.GetAppend(keys[i*keyBytes:(i+1)*keyBytes], dst[:0])
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return StatusMissing
			}
			return StatusFailure
		}
		if len(val) > valueBytes {
			return StatusShortBuffer
		}
		if len(val) != valueBytes {
			return StatusWrongLength
		}
		if len(val) > 0 && &val[0] != &dst[0] {
			copy(dst, val)
		}
	}
	return int32(batchSize * valueBytes)
}

// ValidShape bounds arithmetic and foreign buffer sizes before pointer conversion.
func ValidShape(batchSize, keyBytes, valueBytes int) bool {
	return batchSize >= 1 && batchSize <= 1024 && keyBytes >= 1 && keyBytes <= 4096 && valueBytes >= 0 && valueBytes <= 1048576 && batchSize*(keyBytes+valueBytes) <= 16<<20
}

func HeapTotals() (allocatedBytes, allocatedObjects uint64) {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.TotalAlloc, stats.Mallocs
}

const (
	handleSlotBits = 12
	maxHandles     = 1 << handleSlotBits
	handleSlotMask = maxHandles - 1
)

type handleSlot struct {
	gen atomic.Uint64
	mu  sync.RWMutex
	db  *DB
}

var (
	handleTable [maxHandles]handleSlot
	handleRegMu sync.Mutex
	handleFree  []uint32
	handleNext  uint32
	handleGen   atomic.Uint64
)

// Lease holds a shared in-flight read lock on a registered DB handle.
// Callers must invoke Release exactly once after Acquire returns true.
type Lease struct {
	slot *handleSlot
	db   *DB
}

func (l Lease) DB() *DB { return l.db }

func (l Lease) Release() {
	if l.slot != nil {
		l.slot.mu.RUnlock()
	}
}

func Register(db *DB) uint64 {
	if db == nil {
		return 0
	}
	handleRegMu.Lock()
	var idx uint32
	if n := len(handleFree); n > 0 {
		idx = handleFree[n-1]
		handleFree = handleFree[:n-1]
	} else {
		if handleNext >= maxHandles {
			handleRegMu.Unlock()
			return 0
		}
		idx = handleNext
		handleNext++
	}
	handleRegMu.Unlock()

	gen := handleGen.Add(1)
	if gen == 0 || (gen<<handleSlotBits) == 0 {
		gen = handleGen.Add(1)
	}
	handle := (gen << handleSlotBits) | uint64(idx)
	slot := &handleTable[idx]
	slot.mu.Lock()
	slot.db = db
	slot.gen.Store(handle)
	slot.mu.Unlock()
	return handle
}

func Acquire(handle uint64) (Lease, bool) {
	if handle == 0 {
		return Lease{}, false
	}
	slot := &handleTable[handle&handleSlotMask]
	if slot.gen.Load() != handle {
		return Lease{}, false
	}
	slot.mu.RLock()
	if slot.gen.Load() != handle || slot.db == nil {
		slot.mu.RUnlock()
		return Lease{}, false
	}
	return Lease{slot: slot, db: slot.db}, true
}

func IsActive(handle uint64) bool {
	if handle == 0 {
		return false
	}
	return handleTable[handle&handleSlotMask].gen.Load() == handle
}

func Use(handle uint64, fn func(*DB) int32) int32 {
	lease, ok := Acquire(handle)
	if !ok {
		return StatusInvalid
	}
	rc := fn(lease.db)
	lease.Release()
	return rc
}

func Close(handle uint64) int32 {
	if handle == 0 {
		return StatusInvalid
	}
	idx := uint32(handle & handleSlotMask)
	slot := &handleTable[idx]
	if !slot.gen.CompareAndSwap(handle, 0) {
		return StatusInvalid
	}
	slot.mu.Lock()
	db := slot.db
	slot.db = nil
	err := db.Close()
	slot.mu.Unlock()

	handleRegMu.Lock()
	handleFree = append(handleFree, idx)
	handleRegMu.Unlock()
	if err != nil {
		return StatusFailure
	}
	return 0
}

func Key(dst []byte, id int) { binary.BigEndian.PutUint64(dst, uint64(id)) }

func Value(dst []byte, id int) {
	for j := range dst {
		dst[j] = byte(id*17 + j*13 + (id >> 8))
	}
}

func FixtureBuffers(count, start int, fillValues bool) ([]byte, []byte) {
	keys := make([]byte, count*KeyBytes)
	vals := make([]byte, count*ValueBytes)
	for i := 0; i < count; i++ {
		id := ((start + i) * 40503) & (KeyCount - 1)
		Key(keys[i*KeyBytes:], id)
		if fillValues {
			Value(vals[i*ValueBytes:(i+1)*ValueBytes], id)
		}
	}
	return keys, vals
}

func Seed(db *DB) error {
	for i := 0; i < KeyCount; i += 256 {
		keys, vals := FixtureBuffers(256, i, true)
		if rc := IO(db, OpWrite, 256, KeyBytes, ValueBytes, keys, vals); rc != 0 {
			return fmt.Errorf("seed %d: %d", i, rc)
		}
	}
	return nil
}

// Verify reads every byte via iterator after reopen, checking each key once in sorted order.
func Verify(db *DB) int32 { return VerifyChanges(db, 0, 0) }

func VerifyChanges(db *DB, changedCount int, rev byte) int32 {
	changed := make([]bool, KeyCount)
	for i := 0; i < changedCount; i++ {
		changed[(i*40503)&(KeyCount-1)] = true
	}
	it, err := db.Iterator(nil, nil)
	if err != nil {
		return StatusFailure
	}
	defer it.Close()
	i := 0
	var key [KeyBytes]byte
	var val [ValueBytes]byte
	for ; it.Valid(); it.Next() {
		Key(key[:], i)
		Value(val[:], i)
		if i < KeyCount && changed[i] {
			val[0] ^= rev
		}
		if !bytes.Equal(key[:], it.Key()) || !bytes.Equal(val[:], it.Value()) {
			return StatusFailure
		}
		i++
	}
	if it.Error() != nil {
		return StatusFailure
	}
	return int32(i)
}
