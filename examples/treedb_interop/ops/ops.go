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

// All inputs which outlive a foreign call are copied. GetAppend populates caller memory;
// if Go grew the slice (value larger than supplied capacity), return Short, not a Go pointer.
// For multi-get, the uniform-width example requires all lengths equal to the stride.
// Codes are stable even for missing vs present-empty. A failed call may have partial output.
func IO(d *DB, op, n, kw, vw int, keys, values []byte) int32 {
	if !ValidShape(n, kw, vw) || len(keys) != n*kw || len(values) != n*vw {
		return Invalid
	}
	if op == OpNoop {
		return int32(n * vw)
	}
	if op == OpRead {
		for i := 0; i < n; i++ {
			dst := values[i*vw : (i+1)*vw : (i+1)*vw]
			v, e := d.GetAppend(keys[i*kw:(i+1)*kw], dst[:0])
			if errors.Is(e, tree.ErrKeyNotFound) {
				return Missing
			}
			if e != nil {
				return Failure
			}
			if len(v) > vw {
				return Short
			}
			if n == 1 {
				return int32(len(v))
			}
			if len(v) != vw {
				return WrongLength
			}
		}
		return int32(n * vw)
	}
	if op == 1 {
		if n == 1 {
			if e := d.SetSync(bytes.Clone(keys), bytes.Clone(values)); e != nil {
				return Failure
			}
			return 0
		}
		b := d.NewBatch()
		defer b.Close()
		for i := 0; i < n; i++ {
			if e := b.Set(bytes.Clone(keys[i*kw:(i+1)*kw]), bytes.Clone(values[i*vw:(i+1)*vw])); e != nil {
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

// ValidShape bounds arithmetic and foreign buffer sizes before pointer conversion.
func ValidShape(n, kw, vw int) bool {
	return n >= 1 && n <= 1024 && kw >= 1 && kw <= 4096 && vw >= 0 && vw <= 1048576 && n*(kw+vw) <= 16<<20
}
func HeapTotals() (allocatedBytes, allocatedObjects uint64) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.TotalAlloc, m.Mallocs
}

var handles sync.Map
var seq atomic.Uint64

type guard struct {
	mu sync.RWMutex
	d  *DB
}

func Register(d *DB) uint64 { h := seq.Add(1); handles.Store(h, &guard{d: d}); return h }
func Use(h uint64, f func(*DB) int32) int32 {
	x, ok := handles.Load(h)
	if !ok {
		return Invalid
	}
	g := x.(*guard)
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.d == nil {
		return Invalid
	}
	return f(g.d)
}
func Close(h uint64) int32 {
	x, ok := handles.LoadAndDelete(h)
	if !ok {
		return Invalid
	}
	g := x.(*guard)
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.d.Close()
	g.d = nil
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
		if rc := IO(d, 1, 256, K, V, k, v); rc != 0 {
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
