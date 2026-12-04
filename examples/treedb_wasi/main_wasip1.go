//go:build wasip1 && wasm

// This reactor deliberately exposes a small synchronous binary API. All engine
// state and the real storage code run inside Go Wasm, not the native host.
package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"unsafe"

	treedb "github.com/snissn/gomap/TreeDB"
)

const (
	capacity = 2 << 20
	maxKey   = 4096
	maxValue = 1 << 20
	maxBatch = 64
	maxScan  = 256
)

var workspace [capacity]byte
var database *treedb.DB
var errorSize uint32

func main() {}

//go:wasmexport treedb_buffer
func buffer() uint32 { return uint32(uintptr(unsafe.Pointer(&workspace[0]))) }

//go:wasmexport treedb_capacity
func bufferCapacity() uint32 { return capacity }

//go:wasmexport treedb_error_len
func errorLen() uint32 { return errorSize }

func failure(err error) int32 {
	errorSize = uint32(copy(workspace[:], err.Error()))
	return -2
}

func readPair(in []byte) (k, v, remaining []byte, err error) {
	if len(in) < 8 {
		return nil, nil, nil, errors.New("truncated key/value lengths")
	}
	kl := binary.LittleEndian.Uint32(in)
	vl := binary.LittleEndian.Uint32(in[4:])
	if kl > maxKey || vl > maxValue || uint64(kl)+uint64(vl) > uint64(len(in)-8) {
		return nil, nil, nil, errors.New("invalid key/value frame")
	}
	return in[8 : 8+kl], in[8+kl : 8+kl+vl], in[8+kl+vl:], nil
}

func withPair(in []byte, fn func(k, v []byte) error) error {
	k, v, rest, e := readPair(in)
	if e != nil {
		return e
	}
	if len(rest) != 0 {
		return errors.New("extra bytes in key/value frame")
	}
	return fn(k, v)
}

func appendPair(out, k, v []byte) []byte {
	out = binary.LittleEndian.AppendUint32(out, uint32(len(k)))
	out = binary.LittleEndian.AppendUint32(out, uint32(len(v)))
	out = append(out, k...)
	return append(out, v...)
}

func batch(input []byte) (err error) {
	if len(input) < 4 {
		return errors.New("truncated batch count")
	}
	n := binary.LittleEndian.Uint32(input)
	if n == 0 || n > maxBatch {
		return errors.New("invalid batch count")
	}
	b := database.NewBatchWithSize(int(n))
	defer func() { err = errors.Join(err, b.Close()) }()
	rest := input[4:]
	for range n {
		k, v, next, e := readPair(rest)
		if e != nil {
			return e
		}
		if e = b.Set(k, v); e != nil {
			return e
		}
		rest = next
	}
	if len(rest) != 0 {
		return errors.New("extra bytes in batch")
	}
	return b.WriteSync()
}

func scan(lo, hi []byte, limit int, stopAtLimit bool) (out []byte, err error) {
	if len(hi) > maxKey {
		return nil, errors.New("invalid range limit")
	}
	it, e := database.Iterator(lo, hi)
	if e != nil {
		return nil, e
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	out = make([]byte, 4)
	count := 0
	var key []byte
	for ; it.Valid(); it.Next() {
		if count == limit {
			if stopAtLimit {
				break
			}
			return nil, errors.New("range exceeds WASI demo row limit")
		}
		// Copy before loading the value. The prefix-compressed leaf
		// prefetch may use the node's scratch to inspect later keys.
		key = it.KeyCopy(key[:0])
		k, v := key, it.Value()
		if len(out)+8+len(k)+len(v) > capacity {
			return nil, errors.New("range exceeds WASI demo response limit")
		}
		out = appendPair(out, k, v)
		count++
	}
	binary.LittleEndian.PutUint32(out, uint32(count))
	return out, it.Error()
}

// readFixedBatch matches the #6104 one-snapshot, fixed-width read path.
func readFixedBatch(keys []byte) (out []byte, err error) {
	const kb, vb = 8, 128
	if len(keys) == 0 || len(keys)%kb != 0 || len(keys)/kb > maxBatch {
		return nil, errors.New("invalid fixed-width batch keys")
	}
	snap := database.AcquireSnapshot()
	if snap == nil {
		return nil, errors.New("could not acquire snapshot")
	}
	defer snap.Close()
	out = workspace[:len(keys)/kb*vb]
	for i := range len(keys) / kb {
		pos := i * vb
		actual, err := snap.GetAppend(keys[i*kb:(i+1)*kb], out[pos:pos:pos+vb])
		if err != nil {
			return nil, err
		}
		if len(actual) != vb {
			return nil, errors.New("expected fixed-width batch value")
		}
		copy(out[pos:pos+vb], actual)
	}
	return out, nil
}

//go:wasmexport treedb_call
func call(op, n uint32) int32 {
	errorSize = 0
	if n > capacity {
		return failure(errors.New("request exceeds WASI demo buffer"))
	}
	// The native host must not be able to overwrite bytes that an engine
	// operation retains. Result and request use a shared bounded mailbox.
	input := bytes.Clone(workspace[:n])
	if op == 0 {
		if n != 0 || database != nil {
			return failure(errors.New("open takes no input and only one store at a time"))
		}
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, "/db")
		db, e := treedb.Open(opts)
		if e != nil {
			return failure(fmt.Errorf("open /db: %w", e))
		}
		if db.DurabilityMode() != "wal_on_sync" || db.ResolvedProfile() != treedb.ProfileCommandWALDurable {
			return failure(errors.Join(errors.New("unexpected durability profile"), db.Close()))
		}
		database = db
		return 0
	}
	if database == nil {
		return failure(errors.New("store is not open"))
	}
	var out []byte
	var err error
	switch op {
	case 1:
		err = withPair(input, database.SetSync)
	case 2:
		if n > maxKey {
			return failure(errors.New("key is too large"))
		}
		out, err = database.GetAppend(input, workspace[:0])
		if errors.Is(err, treedb.ErrKeyNotFound) {
			return -1
		}
	case 3:
		err = batch(input)
	case 4:
		err = withPair(input, func(lo, hi []byte) error { out, err = scan(lo, hi, maxScan, false); return err })
	case 5:
		if n > maxKey {
			return failure(errors.New("key is too large"))
		}
		err = database.DeleteSync(input)
	case 6:
		if n != 0 {
			return failure(errors.New("checkpoint takes no input"))
		}
		err = database.Checkpoint()
	case 7:
		if n != 0 {
			return failure(errors.New("close takes no input"))
		}
		err = database.Close()
		database = nil
	case 8:
		out = input // measure mailbox round trip without storage access
	case 9:
		out, err = readFixedBatch(input)
	case 10:
		if len(input) != 8 {
			return failure(errors.New("invalid fixed-width scan start"))
		}
		out, err = scan(input, nil, maxBatch, true)
	default:
		err = fmt.Errorf("unknown WASI demo op %d", op)
	}
	if err != nil {
		return failure(err)
	}
	if len(out) > capacity {
		return failure(errors.New("response exceeds WASI demo buffer"))
	}
	return int32(copy(workspace[:], out))
}
