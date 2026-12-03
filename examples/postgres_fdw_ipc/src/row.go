package main

import (
	"encoding/binary"
	"errors"
)

// The shared owner is a single long-lived process, so each SQL row is stored as
// ONE native TreeDB KV entry: [version:1B][bucket:8B ordered BE][payload:N bytes].
// Values above ValueLog.PointerThreshold are stored natively in TreeDB's value log.
const (
	rowVersion   byte = 2
	rowHeaderLen      = 9
	maxPayload        = 1 << 20 // explicitly bounded experimental SQL row format
)

var (
	errInvalidRow      = errors.New("invalid native FDW row header/version")
	errPayloadTooLarge = errors.New("TreeDB FDW payload exceeds maximum length")
)

func parseRow(v []byte) (bucket int64, payload []byte, err error) {
	if len(v) < rowHeaderLen || v[0] != rowVersion {
		return 0, nil, errInvalidRow
	}
	if len(v)-rowHeaderLen > maxPayload {
		return 0, nil, errPayloadTooLarge
	}
	return decodeInt64(v[1:9]), v[rowHeaderLen:], nil
}

func encodeRow(dst []byte, bucket int64, payload []byte) ([]byte, error) {
	if len(payload) > maxPayload {
		return dst, errPayloadTooLarge
	}
	need := rowHeaderLen + len(payload)
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	dst[0] = rowVersion
	binary.BigEndian.PutUint64(dst[1:9], uint64(bucket)^(1<<63))
	copy(dst[rowHeaderLen:], payload)
	return dst, nil
}
