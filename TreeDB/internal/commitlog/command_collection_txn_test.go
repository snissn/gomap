package commitlog

import (
	"encoding/binary"
	"errors"
	"testing"
)

func TestDecodeCollectionTxnBatchPayload_RejectsOversizedCountsWithoutAlloc(t *testing.T) {
	// Truncated header claiming 0xffffffff batches.
	truncCols := []byte{0x01, 0x00, 0xff, 0xff, 0xff, 0xff}
	if _, err := DecodeCollectionTxnBatchPayload(truncCols); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt for huge colCount, got %v", err)
	}

	// Valid colCount=1, name="a", huge putCount=0xffffffff.
	var truncPuts []byte
	truncPuts = binary.LittleEndian.AppendUint16(truncPuts, collectionTxnBatchPayloadVersionV1)
	truncPuts = binary.LittleEndian.AppendUint32(truncPuts, 1)
	truncPuts = binary.LittleEndian.AppendUint32(truncPuts, 1)
	truncPuts = append(truncPuts, 'a')
	truncPuts = binary.LittleEndian.AppendUint32(truncPuts, 0xffffffff)
	truncPuts = append(truncPuts, make([]byte, 32)...)
	if _, err := DecodeCollectionTxnBatchPayload(truncPuts); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt for huge putCount, got %v", err)
	}

	// Valid colCount=1, name="a", putCount=0, huge delCount=0xffffffff.
	var truncDels []byte
	truncDels = binary.LittleEndian.AppendUint16(truncDels, collectionTxnBatchPayloadVersionV1)
	truncDels = binary.LittleEndian.AppendUint32(truncDels, 1)
	truncDels = binary.LittleEndian.AppendUint32(truncDels, 1)
	truncDels = append(truncDels, 'a')
	truncDels = binary.LittleEndian.AppendUint32(truncDels, 0)
	truncDels = binary.LittleEndian.AppendUint32(truncDels, 0xffffffff)
	truncDels = append(truncDels, make([]byte, 32)...)
	if _, err := DecodeCollectionTxnBatchPayload(truncDels); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt for huge delCount, got %v", err)
	}
}
