//go:build postgres_fdw && cgo

package main

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Outer leaves use 4 KiB pager pages. Keep every SQL value's physical
// fragments below inlinePointerThreshold (1600 B) and <= 1536 B so at least
// two max-sized entries fit on every 4 KiB leaf page (preventing ErrNodeFull)
// while never opening a value-log append segment on backend handoffs.
const (
	inlineValue                 = 1536
	inlinePointerThreshold      = 1600
	headerLen                   = 13 // format version, ordered bucket, big-endian payload length
	firstBytes                  = inlineValue - headerLen
	maxPayload                  = 1 << 20 // explicitly bounded experimental SQL row format
	version                byte = 1
	overflow               byte = 3
)

type nativeKV interface {
	Get([]byte) ([]byte, error)
	Set([]byte, []byte) error
	Delete([]byte) error
}
type rowShape struct {
	bucket int64
	n      int
	first  []byte
}

func chunkCount(n int) int {
	if n <= firstBytes {
		return 0
	}
	return (n - firstBytes + inlineValue - 1) / inlineValue
}

func fillChunkKey(dst *[13]byte, id int64, idx int) []byte {
	dst[0] = overflow
	binary.BigEndian.PutUint64(dst[1:9], uint64(id)^(1<<63))
	binary.BigEndian.PutUint32(dst[9:], uint32(idx))
	return dst[:]
}

func parseRow(v []byte) (rowShape, error) {
	if len(v) < headerLen || v[0] != version {
		return rowShape{}, errors.New("invalid native FDW row header/version")
	}
	n := uint64(binary.BigEndian.Uint32(v[9:13]))
	if n > maxPayload || len(v) != headerLen+min(int(n), firstBytes) {
		return rowShape{}, errors.New("invalid native FDW row length")
	}
	return rowShape{num(v[1:9]), int(n), v[13:]}, nil
}

func writeData(kv nativeKV, id, bucket int64, payload []byte, oldN int) error {
	var scratch [inlineValue]byte
	var pk [9]byte
	return writeDataBuffered(kv, fillPrimaryKey(&pk, id), id, bucket, payload, oldN, scratch[:])
}

func inlineRow(scratch []byte, bucket int64, payload []byte) []byte {
	first := min(len(payload), firstBytes)
	h := scratch[:headerLen+first]
	h[0] = version
	binary.BigEndian.PutUint64(h[1:9], uint64(bucket)^(1<<63))
	binary.BigEndian.PutUint32(h[9:13], uint32(len(payload)))
	copy(h[headerLen:], payload[:first])
	return h
}

// kv.Set owns a copy of key and value before returning (including any C
// payload slice), so reusing the caller's header and key buffers is safe across writes.
func writeDataBuffered(kv nativeKV, pk []byte, id, bucket int64, payload []byte, oldN int, scratch []byte) error {
	if len(payload) > maxPayload {
		return fmt.Errorf("TreeDB FDW payload exceeds %d bytes", maxPayload)
	}
	h := inlineRow(scratch, bucket, payload)
	first := len(h) - headerLen
	if e := kv.Set(pk, h); e != nil {
		return e
	}
	for i, start := 0, first; start < len(payload); i, start = i+1, start+inlineValue {
		if e := kv.Set(fillChunkKey(&fragmentKey, id, i), payload[start:min(len(payload), start+inlineValue)]); e != nil {
			return e
		}
	}
	return removeChunks(kv, id, chunkCount(len(payload)), chunkCount(oldN))
}

func removeChunks(kv nativeKV, id int64, start, end int) error {
	for i := start; i < end; i++ {
		if e := kv.Delete(fillChunkKey(&fragmentKey, id, i)); e != nil {
			return e
		}
	}
	return nil
}

func readData(kv nativeKV, id int64, r rowShape) ([]byte, error) {
	if r.n == len(r.first) {
		return r.first, nil
	}
	out := make([]byte, r.n)
	copy(out, r.first)
	for i, start := 0, len(r.first); start < r.n; i, start = i+1, start+inlineValue {
		b, e := kv.Get(fillChunkKey(&fragmentKey, id, i))
		if e != nil {
			return nil, e
		}
		need := min(inlineValue, r.n-start)
		if len(b) != need {
			return nil, fmt.Errorf("missing or invalid TreeDB payload chunk %d for id %d", i, id)
		}
		copy(out[start:], b)
	}
	return out, nil
}
