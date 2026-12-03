// Shared storage operations. buf is caller-owned, never retained. This small
// uniform-stride ABI is a measured spike, not a complete general-purpose SDK.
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

const N = 16384
const K = 8
const V = 128

const (
	OpRead  = 0
	OpWrite = 1
	OpNoop  = 2
)

const (
	Missing     int32 = -1
	Short       int32 = -2
	Invalid     int32 = -3
	Failure     int32 = -4
	WrongLength int32 = -5
)

type DB = tree.DB

func Open(p string) (*DB, error) {
	d, e := tree.Open(tree.OptionsFor(tree.ProfileCommandWALDurable, p))
	if e == nil && (d.ResolvedProfile() != tree.ProfileCommandWALDurable || d.DurabilityMode() != "wal_on_sync") {
		d.Close()
		return nil, fmt.Errorf("unexpected durability %s", d.DurabilityMode())
	}
	return d, e
}

// IO executes a single or uniform-stride batched read, sync write, or no-op
// control against d. Single-key reads use DB.GetAppend (zero-allocation pooled
// backend guard); multi-key reads acquire one consistent Snapshot and reuse
// caller-owned values slices via Snapshot.GetAppend. Public SetSync and
// Batch.Set copy key/value inputs on ingress before returning, so caller
// buffers may be reused immediately. For multi-get, the uniform-width example
// requires all lengths equal to the stride. Codes are stable even for missing
// vs present-empty. A failed call may have partial output.
func IO(d *DB, op, n, kw, vw int, keys, values []byte) int32 {
	if !ValidShape(n, kw, vw) || len(keys) != n*kw || len(values) != n*vw {
		return Invalid
	}
	if op == OpNoop {
		return int32(n * vw)
	}
	if d == nil {
		return Invalid
	}
	if op == OpRead {
		if n == 1 {
			v, e := d.GetAppend(keys, values[:0:vw])
			if e != nil {
				if errors.Is(e, tree.ErrKeyNotFound) {
					return Missing
				}
				return Failure
			}
			if len(v) > vw {
				return Short
			}
			if len(v) > 0 && &v[0] != &values[0] {
				copy(values, v)
			}
			return int32(len(v))
		}
		return ioReadMany(d, n, kw, vw, keys, values)
	}
	if op == OpWrite {
		if n == 1 {
			if e := d.SetSync(keys, values); e != nil {
				return Failure
			}
			return 0
		}
		b := d.NewBatchWithSize(n)
		if b == nil {
			return Failure
		}
		defer b.Close()
		for i := 0; i < n; i++ {
			if e := b.Set(keys[i*kw:(i+1)*kw], values[i*vw:(i+1)*vw]); e != nil {
				return Failure
			}
		}
		if e := b.WriteSync(); e != nil {
			return Failure
		}
		return 0
	}
	return Invalid
}

func ioReadMany(d *DB, n, kw, vw int, keys, values []byte) int32 {
	snap := d.AcquireSnapshot()
	if snap == nil {
		return Failure
	}
	defer snap.Close()
	for i := 0; i < n; i++ {
		dst := values[i*vw : (i+1)*vw : (i+1)*vw]
		v, e := snap.GetAppend(keys[i*kw:(i+1)*kw], dst[:0])
		if e != nil {
			if errors.Is(e, tree.ErrKeyNotFound) {
				return Missing
			}
			return Failure
		}
		if len(v) > vw {
			return Short
		}
		if len(v) != vw {
			return WrongLength
		}
		if len(v) > 0 && &v[0] != &dst[0] {
			copy(dst, v)
		}
	}
	return int32(n * vw)
}

// ValidShape bounds arithmetic and foreign buffer sizes before pointer conversion.
func ValidShape(n, kw, vw int) bool {
	return n >= 1 && n <= 1024 && kw >= 1 && kw <= 4096 && vw >= 0 && vw <= 1048576 && n*(kw+vw) <= 16<<20
}

func HeapTotals() (allocatedBytes, allocatedObjects uint64) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.TotalAlloc, m.Mallocs
}

const (
	handleSlotBits = 12
	maxHandles     = 1 << handleSlotBits
	handleSlotMask = maxHandles - 1
)

type handleSlot struct {
	gen atomic.Uint64
	mu  sync.RWMutex
	d   *DB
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
	d    *DB
}

func (l Lease) DB() *DB { return l.d }

func (l Lease) Release() {
	if l.slot != nil {
		l.slot.mu.RUnlock()
	}
}

func Register(d *DB) uint64 {
	if d == nil {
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
	h := (gen << handleSlotBits) | uint64(idx)
	slot := &handleTable[idx]
	slot.mu.Lock()
	slot.d = d
	slot.gen.Store(h)
	slot.mu.Unlock()
	return h
}

func Acquire(h uint64) (Lease, bool) {
	if h == 0 {
		return Lease{}, false
	}
	slot := &handleTable[h&handleSlotMask]
	if slot.gen.Load() != h {
		return Lease{}, false
	}
	slot.mu.RLock()
	if slot.gen.Load() != h || slot.d == nil {
		slot.mu.RUnlock()
		return Lease{}, false
	}
	return Lease{slot: slot, d: slot.d}, true
}

func IsActive(h uint64) bool {
	if h == 0 {
		return false
	}
	return handleTable[h&handleSlotMask].gen.Load() == h
}

func Use(h uint64, f func(*DB) int32) int32 {
	l, ok := Acquire(h)
	if !ok {
		return Invalid
	}
	rc := f(l.d)
	l.Release()
	return rc
}

func Close(h uint64) int32 {
	if h == 0 {
		return Invalid
	}
	idx := uint32(h & handleSlotMask)
	slot := &handleTable[idx]
	if !slot.gen.CompareAndSwap(h, 0) {
		return Invalid
	}
	slot.mu.Lock()
	d := slot.d
	slot.d = nil
	e := d.Close()
	slot.mu.Unlock()

	handleRegMu.Lock()
	handleFree = append(handleFree, idx)
	handleRegMu.Unlock()
	if e != nil {
		return Failure
	}
	return 0
}

func Key(dst []byte, i int) { binary.BigEndian.PutUint64(dst, uint64(i)) }
func Value(dst []byte, i int) {
	for j := range dst {
		dst[j] = byte(i*17 + j*13 + (i >> 8))
	}
}
func Buffer(n, start int, write bool) ([]byte, []byte) {
	k := make([]byte, n*K)
	v := make([]byte, n*V)
	for i := 0; i < n; i++ {
		id := ((start + i) * 40503) & (N - 1)
		Key(k[i*K:], id)
		if write {
			Value(v[i*V:(i+1)*V], id)
		}
	}
	return k, v
}
func Seed(d *DB) error {
	for i := 0; i < N; i += 256 {
		k, v := Buffer(256, i, true)
		if rc := IO(d, OpWrite, 256, K, V, k, v); rc != 0 {
			return fmt.Errorf("seed %d: %d", i, rc)
		}
	}
	return nil
}

// read-after-reopen: every byte via iterator, each key exactly once in order.
func Verify(d *DB) int32 { return VerifyChanges(d, 0, 0) }
func VerifyChanges(d *DB, count int, rev byte) int32 {
	changed := make([]bool, N)
	for i := 0; i < count; i++ {
		changed[(i*40503)&(N-1)] = true
	}
	it, e := d.Iterator(nil, nil)
	if e != nil {
		return Failure
	}
	defer it.Close()
	i := 0
	var k [K]byte
	var v [V]byte
	for ; it.Valid(); it.Next() {
		Key(k[:], i)
		Value(v[:], i)
		if i < N && changed[i] {
			v[0] ^= rev
		}
		if !bytes.Equal(k[:], it.Key()) || !bytes.Equal(v[:], it.Value()) {
			return Failure
		}
		i++
	}
	if it.Error() != nil {
		return Failure
	}
	return int32(i)
}
